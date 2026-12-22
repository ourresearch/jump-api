# coding: utf-8

import argparse
import os
import random
from time import monotonic, sleep
import boto3
import sentry_sdk

from app import s3_client
from app import get_db_cursor
from app import db
from counter import CounterInput
from perpetual_access import PerpetualAccessInput
from journal_price import JournalPriceInput
from filter_titles import FilterTitlesInput

# A customer's upload is never deleted because we failed to load it (oxjob #3837). It stays in the upload bucket, the site
# goes on showing it as processing, Sentry hears of each failure, and it's tried again after these pauses, then hourly.
RETRY_WAITS_SECONDS = [5, 30, 60, 300, 3600]


def end_db_session():
    # openalex.py queries the database when it's imported and leaves the session open. Redshift ends idle sessions, so
    # the day's first upload used to fail on its first query. After this, the next query takes a connection the pool
    # has just checked.
    try:
        db.session.remove()
    except Exception as e:
        print("dropping a dead database session: {}".format(e))
        db.session.registry.clear()


def delete_files_marked_for_delete():
    try:
        command = """select * from jump_raw_file_upload_object where to_delete_date is not null"""
        with get_db_cursor() as cursor:
            cursor.execute(command)
            raw_file_upload_rows_to_delete = cursor.fetchall()
        for row_to_delete in raw_file_upload_rows_to_delete:
            file = row_to_delete["file"]
            package_id = row_to_delete["package_id"]
            if file == "price":
                JournalPriceInput().delete(package_id)
            elif file == "perpetual-access":
                PerpetualAccessInput().delete(package_id)
            elif file == "filter":
                FilterTitlesInput().delete(package_id)
            else:
                report_name = "jr1"
                if "-" in file:
                    report_name = file.split("-")[1]
                CounterInput().delete(package_id, report_name=report_name)
            # the delete will also delete the raw row which will take it off this queue

    except Exception as e:
        sentry_sdk.capture_exception(e)
        print(("Error: exception1 {} during parse_uploads".format(e)))
    finally:
        end_db_session()


def get_loader(filetype):
    if filetype.startswith("counter"):
        return CounterInput()
    elif filetype.startswith("perpetual-access"):
        return PerpetualAccessInput()
    elif filetype.startswith("price"):
        return JournalPriceInput()
    elif filetype.startswith("filter"):
        return FilterTitlesInput()
    return None


def load_file(filename, package_id, filetype, preprocess_bucket, finished_bucket):
    loader = get_loader(filetype)
    if not loader:
        return

    print(("loading {} {}".format(package_id, filetype)))
    s3_clientobj = s3_client.get_object(Bucket=preprocess_bucket, Key=filename)
    contents_string = s3_clientobj["Body"].read()
    with open(filename, "wb") as temp_file:
        temp_file.write(contents_string)

    loader.load(package_id, filename, filetype, commit=True)

    print(("moving file {}".format(filename)))
    s3_resource = boto3.resource("s3")
    copy_source = {"Bucket": preprocess_bucket, "Key": filename}
    s3_resource.meta.client.copy(copy_source, finished_bucket, filename)
    if s3_client.head_object(Bucket=preprocess_bucket, Key=filename)["LastModified"] != s3_clientobj["LastModified"]:
        print(("{} was uploaded again while it loaded, leaving the new one queued".format(filename)))
        return
    s3_resource.Object(preprocess_bucket, filename).delete()
    print("moved")


def load_uploaded_files(failures):
    """failures: {(filename, last modified): (tries, time of the next try)}, kept between calls. A file uploaded again
    starts afresh."""
    try:
        preprocess_bucket = "unsub-file-uploads-preprocess-testing" if os.getenv("TESTING_DB") else "unsub-file-uploads-preprocess"
        finished_bucket = "unsub-file-uploads-testing" if os.getenv("TESTING_DB") else "unsub-file-uploads"
        preprocess_files = s3_client.list_objects(Bucket=preprocess_bucket).get("Contents", [])
    except Exception as e:
        sentry_sdk.capture_exception(e)
        print(("Error: exception2 {} during parse_uploads listing uploads".format(e)))
        return

    for preprocess_file in preprocess_files:
        filename, last_modified = upload = (preprocess_file["Key"], preprocess_file["LastModified"])
        try:
            package_id, filetype = filename.split(".")[0].rsplit("_", 1)
        except ValueError:
            # not a valid file, skip it
            continue

        tries, next_try = failures.get(upload, (0, 0))
        if monotonic() < next_try:
            continue

        try:
            load_file(filename, package_id, filetype, preprocess_bucket, finished_bucket)
            failures.pop(upload, None)
        except Exception as e:
            sentry_sdk.capture_exception(e)
            wait = RETRY_WAITS_SECONDS[min(tries, len(RETRY_WAITS_SECONDS) - 1)]
            failures[upload] = (tries + 1, monotonic() + wait)
            print(("Error: exception2 {} during parse_uploads on file {}, try {}, next in {}s".format(
                e, filename, tries + 1, wait)))
        finally:
            end_db_session()


def parse_uploads():
    failures = {}
    while True:
        delete_files_marked_for_delete()
        load_uploaded_files(failures)
        sleep( 2 * random.random())


# python consortium_calculate.py
if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run stuff :)")

    parsed_args = parser.parse_args()
    parsed_vars = vars(parsed_args)

    parse_uploads()

    # package_id = "package-nALodSzDfzqv"
    # loader = PerpetualAccessInput()
    # filename = "/Users/hpiwowar/Downloads/test-perpetual-access.csv"

    # package_id = "package-DhFCs96d2Vnv"
    # loader = CounterInput()
    # filename = "/Users/hpiwowar/Downloads/package-DhFCs96d2Vnv_counter.xls"
    #
    # print loader.load(package_id, filename, commit=True)

    # print loader.delete(package_id)
