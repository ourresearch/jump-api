# coding: utf-8
"""Replace a per-journal table in one transaction, keeping the previous rows of journals a run couldn't fetch
(oxjob #3649).

Unsub's fetch jobs used to truncate their table first and insert as they went, so readers saw a half-empty table
for hours, a crash left it that way, and every journal whose call failed simply vanished. Now a job writes its rows
to a gzipped CSV as it fetches (fetch_and_replace), then replace_table(), in one transaction:
  1. COPYs the CSV, through S3, into a temp table shaped like the live one;
  2. adds the live rows of every journal the run didn't fetch (its calls failed, or the run stopped first);
  3. refuses (raises; the live table is untouched) when the result has fewer rows or journals than its floors;
  4. keeps a copy of the live table (a dated copy is kept if it already exists, so a second run the same day never
     overwrites the copy of the data before the first; a rolling one is replaced);
  5. deletes the live rows and inserts the new ones, so readers see either the old table or the new one.
A rehearsal (--rehearse) does all of it, then rolls back.
"""
import csv
import datetime
import gzip
import os
import random
import tempfile
import uuid
from contextlib import contextmanager

import boto3
from psycopg2.extras import execute_values

import institution_metrics  # a raising, non-autocommit Redshift connection per transaction
from institution_metrics import table_exists
from openalex_fetch import FetchRun, alert

BUCKET = "jump-redshift-staging"


@contextmanager
def transaction(rehearse=False, read_only=False):
    """One Redshift transaction: commits at the end, rolls back on any error, and always rolls back a rehearsal."""
    with institution_metrics.transaction() as cur:
        yield cur
        if rehearse or read_only:
            cur.connection.rollback()
        if rehearse:
            print("rehearsal: everything ran; rolled back", flush=True)


class RowWriter(object):
    """Rows to a local gzipped CSV (None = empty = NULL), so a run holds no rows in memory; deleted on exit."""

    def __init__(self):
        handle, self.path = tempfile.mkstemp(suffix=".csv.gz")
        os.close(handle)
        self.file = gzip.open(self.path, "wt", newline="", encoding="utf-8")
        self.writerows = csv.writer(self.file).writerows

    def __enter__(self):
        return self

    def close(self):
        self.file.close()

    def __exit__(self, *exc):
        self.close()
        os.remove(self.path)


def utc_now():
    return datetime.datetime.utcnow().isoformat()


def load_journals():
    """(issn_l, source id like 'S123') for every journal in openalex_journals, one per ISSN-L.

    shortcut: about 20 ISSN-Ls have two source ids there; the larger id wins, as arbitrary as the ORM's old pick.
    """
    with transaction() as cur:
        cur.execute("""select trim(issn_l), max(id) from openalex_journals
                       where trim(issn_l) != '' and id is not null group by 1 order by 1""")
        return [(issn_l, source_id.rsplit("/", 1)[-1]) for issn_l, source_id in cur.fetchall()]


def copy_csv(cur, table, columns, path):
    """COPY a local gzipped CSV into `table` through S3.

    shortcut: the object stays in the bucket, as the older loaders' do (the app's AWS user may not delete there);
    about 30 MB a week from these jobs, gzipped. A lifecycle rule on the bucket would clear them.
    """
    key = "{}_{}.csv.gz".format(table, uuid.uuid4().hex)
    boto3.client("s3").upload_file(path, BUCKET, key)
    credentials = "aws_access_key_id={};aws_secret_access_key={}".format(
        os.environ["AWS_ACCESS_KEY_ID"], os.environ["AWS_SECRET_ACCESS_KEY"])
    cur.execute("copy {} ({}) from 's3://{}/{}' credentials %s format as csv gzip emptyasnull timeformat 'auto'".format(
        table, ", ".join(columns), BUCKET, key), (credentials,))


def backup_table(cur, table, backup, replace=False):
    if replace:
        cur.execute("drop table if exists {}".format(backup))
    if table_exists(cur, backup):
        print("{}: backup {} exists, kept".format(table, backup), flush=True)
    else:
        cur.execute("create table {} as (select * from {})".format(backup, table))


def _issn_list(cur, name, issn_ls):
    """A temp table `name` (issn_l) holding `issn_ls`."""
    cur.execute("create temp table {} (issn_l varchar(256))".format(name))
    execute_values(cur, "insert into {} (issn_l) values %s".format(name), [(i,) for i in issn_ls], page_size=10000)


def fetch_and_replace(label, table, columns, fetch_batch, batch_size, max_hours, rps, min_rows, min_issn_ls, backup,
                      replace_backup, max_kept_days, live_keys_sql, row_key, limit=None, rehearse=False, check=None,
                      after=None):
    """Fetch every journal (fetch_batch(fetcher, batch) -> rows, or None if it failed) and replace `table`:
      - journals not fetched keep their live rows;
      - journals that had data live and came back without it are asked for again, one by one, before anything is
        written (an empty answer once came back for a journal with works): `live_keys_sql` selects the keys
        (trimmed ISSN-L first) of live data, `row_key(row)` gives a new row's key, or None for a row with no data;
        still without it -> dropped; failed, or no time or budget left to ask -> live rows kept;
      - then one transaction: COPY, kept rows, floors (at least `min_rows` rows and `min_issn_ls` ISSN-Ls, and 80% of
        the live table's; else raise, nothing written), an alert when kept rows are older than `max_kept_days`
        (a journal failing run after run), `backup`, delete + insert, and `after(cur)`.
    `limit` (rehearsals only) takes N journals and drops the floors; `check(run)` may raise to refuse the write."""
    import openalex_fetch
    openalex_fetch.ALERTS = not rehearse
    journals = load_journals()
    random.shuffle(journals)  # different neighbours each run, so no journal is always last or always batched with
    journals = journals[:limit]  # the same odd one
    listed = dict(journals)
    fetched_keys, again_keys = set(), set()
    with RowWriter() as out, RowWriter() as again_out:
        def on_rows(batch, rows, writer=out, keys=fetched_keys):
            writer.writerows(rows)
            keys.update(k for k in map(row_key, rows) if k is not None)

        batches = [journals[i:i + batch_size] for i in range(0, len(journals), batch_size)]
        run = FetchRun(label, rps, max_hours=max_hours).run(batches, fetch_batch, on_rows)
        if check:
            check(run)
        if journals and len(run.failed) == len(journals):
            raise RuntimeError("{}: nothing fetched; {} is unchanged".format(label, table))
        keep = {issn_l for issn_l, _ in run.failed}
        with transaction(read_only=True) as cur:
            cur.execute(live_keys_sql.format(table=table))
            live_keys = {tuple(r) for r in cur.fetchall()}
        vanished = sorted({k[0] for k in live_keys - fetched_keys if k[0] in listed and k[0] not in keep})
        asked_again = []
        if vanished:
            print("{}: {:,} journals had data and came back without it".format(table, len(vanished)), flush=True)
            if len(vanished) > max(100, 0.05 * len(journals)):
                raise RuntimeError("{}: {:,} journals came back without their data; {} is unchanged".format(
                    label, len(vanished), table))
            if run.stopped:
                keep.update(vanished)  # no time or budget left to ask again
            else:
                again = FetchRun(label + " (asked again)", rps, deadline=run.deadline).run(
                    [[(issn_l, listed[issn_l])] for issn_l in vanished], fetch_batch,
                    lambda batch, rows: on_rows(batch, rows, again_out, again_keys))
                keep.update(issn_l for issn_l, _ in again.failed)
                # data goes only when both answers lack it: one that the first answer had and the second lacks keeps
                # the journal's live rows
                asked = set(vanished)
                keep.update(k[0] for k in (live_keys & fetched_keys) - again_keys if k[0] in asked)
                asked_again = vanished
        out.close()
        again_out.close()

        stage = "stage_{}".format(table)
        with transaction(rehearse) as cur:
            cur.execute("create temp table {} (like {})".format(stage, table))
            copy_csv(cur, stage, columns, out.path)
            _issn_list(cur, "redo_issn_l", list(keep | set(asked_again)))
            _issn_list(cur, "keep_issn_l", list(keep))
            cur.execute("delete from {} where trim(issn_l) in (select issn_l from redo_issn_l)".format(stage))
            copy_csv(cur, stage, columns, again_out.path)
            cur.execute("delete from {} where trim(issn_l) in (select issn_l from keep_issn_l)".format(stage))
            cur.execute("insert into {} select * from {} where trim(issn_l) in (select issn_l from keep_issn_l)".format(
                stage, table))
            kept_rows = cur.rowcount
            cur.execute("""select count(*), count(distinct trim(issn_l)),
                           count(distinct case when updated < dateadd(day, -%s, sysdate) then trim(issn_l) end)
                           from {}""".format(stage), (max_kept_days,))
            rows, issn_ls, stale = cur.fetchone()
            cur.execute("select count(*), count(distinct trim(issn_l)) from {}".format(table))
            live_rows, live_issn_ls = cur.fetchone()
            print("{}: new {:,} rows ({:,} kept from before for {:,} journals not fetched; {:,} asked again), {:,} "
                  "ISSN-Ls; live {:,} rows, {:,} ISSN-Ls".format(table, rows, kept_rows, len(keep), len(asked_again),
                                                                issn_ls, live_rows, live_issn_ls), flush=True)
            if stale:
                alert("{}: {:,} journals have rows more than {} days old (their fetch failed run after run)".format(
                    table, stale, max_kept_days), key=table + " stale")
            floor_rows = 0 if limit else max(min_rows, 0.8 * live_rows)
            floor_issn_ls = 0 if limit else max(min_issn_ls, 0.8 * live_issn_ls)
            if rows < floor_rows or issn_ls < floor_issn_ls:
                raise RuntimeError("{}: refused to replace: {:,} rows / {:,} ISSN-Ls, floors {:,.0f} / {:,.0f}; the "
                                   "live table is unchanged".format(table, rows, issn_ls, floor_rows, floor_issn_ls))
            backup_table(cur, table, backup, replace_backup)
            cur.execute("delete from {}".format(table))
            cur.execute("insert into {} select * from {}".format(table, stage))
            print("{}: replaced".format(table), flush=True)
            if after:
                after(cur)


def add_run_args(parser):
    parser.add_argument("--rehearse", help="Do everything, then roll back every write", action="store_true")
    parser.add_argument("--limit", type=int, help="Only the first N journals (with --rehearse, for a check)")


def check_run_args(parser, args):
    if args.limit and not args.rehearse:
        parser.error("--limit only with --rehearse: a partial build would replace the whole table")
    import sentry_setup  # noqa: F401  report a failed run (#1685)
