# coding: utf-8

"""A customer's upload must survive our failures (oxjob #3837). No database or S3 needed: both are faked here."""

import importlib
import sys
import types
from contextlib import contextmanager
from datetime import datetime, timezone

import pytest

UPLOADS, FINISHED = "unsub-file-uploads-preprocess", "unsub-file-uploads"


class FakeS3:
    def __init__(self):
        self.files = {}  # (bucket, key): (contents, last modified)
        self.copies_fail = False
        self.lists_fail = False

    def put(self, key, contents=b"x", minute=0):
        self.files[(UPLOADS, key)] = (contents, datetime(2026, 12, 21, 12, minute, tzinfo=timezone.utc))

    def keys(self, bucket):
        return sorted(k for b, k in self.files if b == bucket)

    # client
    def list_objects(self, Bucket):
        if self.lists_fail:
            raise RuntimeError("S3 is down")
        return {"Contents": [{"Key": k, "Size": len(c), "LastModified": m}
                             for (b, k), (c, m) in sorted(self.files.items()) if b == Bucket]}

    def get_object(self, Bucket, Key):
        contents, last_modified = self.files[(Bucket, Key)]
        return {"Body": types.SimpleNamespace(read=lambda: contents), "LastModified": last_modified}

    def head_object(self, Bucket, Key):
        return {"LastModified": self.files[(Bucket, Key)][1]}

    def copy(self, source, bucket, key):
        if self.copies_fail:
            raise RuntimeError("copy failed")
        self.files[(bucket, key)] = self.files[(source["Bucket"], source["Key"])]

    # resource
    @property
    def meta(self):
        return types.SimpleNamespace(client=self)

    def Object(self, bucket, key):
        return types.SimpleNamespace(delete=lambda: self.files.pop((bucket, key)))


class FakeSession:
    """Dies when left open while idle, like Redshift: the next query then fails."""

    def __init__(self):
        self.open, self.dead, self.queries = False, False, 0

    def query(self):
        self.queries += 1
        if self.dead:
            raise RuntimeError("terminating connection due to session timeout")
        self.open = True

    def go_idle(self):
        self.dead = self.open

    def remove(self):
        self.open = self.dead = False

    def rollback(self):
        self.dead = False


@pytest.fixture
def world(monkeypatch, tmp_path):
    s3, session, clock = FakeS3(), FakeSession(), [1000.0]
    loaded, broken, during_load = [], set(), []

    class Loader:
        def load(self, package_id, filename, filetype, commit=False):
            session.query()
            if filename in broken:
                raise ValueError("can't load this")
            while during_load:
                during_load.pop()()
            loaded.append(filename)

    @contextmanager
    def no_deletes_queued():
        yield types.SimpleNamespace(execute=lambda command: None, fetchall=lambda: [])

    def fake(name, **attrs):
        module = types.ModuleType(name)
        module.__dict__.update(attrs)
        monkeypatch.setitem(sys.modules, name, module)

    fake("app", s3_client=s3, db=types.SimpleNamespace(session=session), get_db_cursor=no_deletes_queued)
    fake("boto3", resource=lambda name: s3)
    fake("sentry_sdk", capture_exception=lambda e: None)
    fake("counter", CounterInput=Loader)
    fake("perpetual_access", PerpetualAccessInput=Loader)
    fake("journal_price", JournalPriceInput=Loader)
    fake("filter_titles", FilterTitlesInput=Loader)
    monkeypatch.delenv("TESTING_DB", raising=False)
    monkeypatch.chdir(tmp_path)
    monkeypatch.delitem(sys.modules, "parse_uploads", raising=False)
    module = importlib.import_module("parse_uploads")
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])
    yield types.SimpleNamespace(s3=s3, session=session, clock=clock, loaded=loaded, broken=broken,
                                during_load=during_load, module=module, failures={})
    sys.modules.pop("parse_uploads", None)


def one_pass(world, seconds_later=0):
    world.clock[0] += seconds_later
    world.module.delete_files_marked_for_delete()
    world.module.load_uploaded_files(world.failures)


def test_first_upload_after_an_idle_spell_loads(world):
    world.session.query()  # openalex.py does this when it's imported, and leaves the session open
    one_pass(world)
    world.session.go_idle()
    world.s3.put("package-a_counter-trj2.csv")
    one_pass(world)
    assert world.loaded == ["package-a_counter-trj2.csv"]
    assert (world.s3.keys(UPLOADS), world.s3.keys(FINISHED)) == ([], ["package-a_counter-trj2.csv"])


def test_a_failed_load_is_retried_not_deleted(world):
    world.s3.put("package-a_price.csv")
    world.broken.add("package-a_price.csv")
    one_pass(world)
    assert world.s3.keys(UPLOADS) == ["package-a_price.csv"]
    world.broken.clear()
    one_pass(world, 1)  # too soon to try again
    assert world.loaded == []
    one_pass(world, 5)
    assert world.loaded == ["package-a_price.csv"]
    assert world.failures == {}


def test_a_failing_file_does_not_hold_up_the_others(world):
    world.s3.put("package-a_price.csv")
    world.s3.put("package-b_price.csv")
    world.broken.add("package-a_price.csv")
    one_pass(world)
    assert world.loaded == ["package-b_price.csv"]


def test_a_file_that_never_loads_stays_queued_and_is_tried_hourly(world):
    world.s3.put("package-a_price.csv", b"prices")
    world.broken.add("package-a_price.csv")
    for _ in range(3 * 3600):  # three hours, a pass a second
        one_pass(world, 1)
    assert world.s3.files[(UPLOADS, "package-a_price.csv")][0] == b"prices"
    assert world.s3.keys(FINISHED) == []
    assert world.session.queries == 7  # 0 s, 5 s, 35 s, 1.6 min, 6.6 min, 1.1 h, 2.1 h


def test_a_loaded_file_that_cannot_be_moved_stays_queued(world):
    world.s3.put("package-a_price.csv")
    world.s3.copies_fail = True
    one_pass(world)
    assert world.s3.keys(UPLOADS) == ["package-a_price.csv"]
    world.s3.copies_fail = False
    one_pass(world, 6)
    assert (world.s3.keys(UPLOADS), world.s3.keys(FINISHED)) == ([], ["package-a_price.csv"])


def test_a_new_upload_that_arrives_during_a_load_is_not_deleted(world):
    world.s3.put("package-a_price.csv", b"old")
    world.during_load.append(lambda: world.s3.put("package-a_price.csv", b"new", minute=1))
    one_pass(world)
    assert world.s3.files[(UPLOADS, "package-a_price.csv")][0] == b"new"
    one_pass(world)
    assert world.loaded == ["package-a_price.csv"] * 2
    assert world.s3.files[(FINISHED, "package-a_price.csv")][0] == b"new"
    assert world.s3.keys(UPLOADS) == []


def test_uploading_the_file_again_starts_afresh(world):
    world.s3.put("package-a_price.csv")
    world.broken.add("package-a_price.csv")
    one_pass(world)
    world.broken.clear()
    world.s3.put("package-a_price.csv", minute=1)
    one_pass(world, 1)
    assert world.loaded == ["package-a_price.csv"]


def test_a_failed_listing_does_not_stop_the_worker(world):
    world.s3.lists_fail = True
    one_pass(world)


def test_a_file_we_do_not_recognise_is_left_alone(world):
    world.s3.put("notes.txt")
    world.s3.put("package-a_core-journals.csv")
    one_pass(world)
    assert world.s3.keys(UPLOADS) == ["notes.txt", "package-a_core-journals.csv"]
