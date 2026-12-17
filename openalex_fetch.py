# coding: utf-8
"""Paced, retrying fetches from the OpenAlex API for Unsub's batch jobs (oxjob #3649).

Why: num_papers.py (daily 03:00 UTC), date_last_doi.py (daily 05:00 UTC) and oa_tables.py (Mondays 23:15 UTC) share
Unsub's API key, which allows 50 requests a second. They used to fire 50-96 requests at once, one or more per
journal, and drop every call that failed, so on 14-15 Dec 2026 about 518K calls were answered 429 and whole journals
went missing from the tables (use_oa_percent swings, journals flagged as not publishing). One TLS error could also
end a run (Sentry UNPAYWALL-JUMP-API-X).

What this gives each job:
- grouped counts for 100 journals in one call (resolve_ids + get_grouped), where a job needs counts, not records;
- one HTTP client and one event loop for the whole run, the key in a header (not in URLs, logs or Sentry);
- requests started at a steady pace (each job its own rate, the three summing under the key's 50 a second);
- retries with backoff on 429, 5xx, timeouts, TLS and connection errors; a 429 also pauses every request of the run;
  a 429 for the daily budget stops the run at once;
- every error caught per request: a batch whose calls still fail is split in two and tried again, down to single
  journals, so one odd journal can't take its neighbours down; what still fails is reported back, never raised;
- a stop when most journals fail or nothing has succeeded for 15 minutes (an outage), or at the deadline
  (pending requests are cancelled): the caller keeps the previous rows of whatever it didn't fetch;
- progress lines, and one summary line at the end, sent to Sentry as an error when any journal wasn't fetched.
"""
import asyncio
import os
import random
import time
from collections import Counter, deque

import httpx

API_URL = "https://api.openalex.org"
WINDOW = 32  # batches in flight: enough to keep the pace when answers are slow
TIMEOUT = 60
MAX_ATTEMPTS = 6
MAX_RETRY_AFTER = 300
ABORT_FAILED_SHARE = 0.5  # of the journals finished, once ABORT_MIN_JOURNALS have
ABORT_MIN_JOURNALS = 500
NO_SUCCESS_SECONDS = 15 * 60
ALERTS = True  # rehearsals turn this off


class Pacer(object):
    """Hands out start times at most `rps` a second, evenly spaced, to every request of the run."""

    def __init__(self, rps):
        self.interval = 1.0 / rps
        self.next_start = 0.0
        self.pauses = 0
        self.lock = asyncio.Lock()

    async def wait(self):
        loop = asyncio.get_running_loop()
        while True:
            async with self.lock:
                start = max(loop.time(), self.next_start)
                self.next_start = start + self.interval
                pauses = self.pauses
            await asyncio.sleep(max(0.0, start - loop.time()))
            if self.pauses == pauses:
                return
            # a 429 paused the run while this request waited: take a new place after the pause

    def pause(self, seconds):
        self.pauses += 1
        self.next_start = max(self.next_start, asyncio.get_running_loop().time() + seconds)


class Fetcher(object):
    """GETs JSON from the API through one client, paced and retried. get() returns None on failure, never raises."""

    def __init__(self, client, pacer, stats, deadline):
        self.client = client
        self.pacer = pacer
        self.stats = stats
        self.deadline = deadline  # time.monotonic() after which no request starts
        self.out_of_budget = False

    def fail(self, error):
        self.stats["errors: " + error] += 1
        self.stats["failed calls"] += 1

    async def get(self, path, params, not_found=None):
        """The answer's JSON; `not_found` (if given) for a 404; None if every attempt failed."""
        error = None
        for attempt in range(1, MAX_ATTEMPTS + 1):
            await self.pacer.wait()
            if time.monotonic() > self.deadline or self.out_of_budget:
                break
            self.stats["calls"] += 1
            try:
                r = await self.client.get(path, params=params)
            except Exception as e:  # timeouts, TLS, resets, closed connections: retry, never end the run
                error = type(e).__name__
            else:
                if r.status_code == 200:
                    try:
                        return r.json()
                    except ValueError:
                        error = "bad JSON"
                elif r.status_code == 404 and not_found is not None:
                    return not_found
                elif r.status_code == 429:
                    self.stats["429s"] += 1
                    if "budget" in r.text.lower():  # the key's daily budget is spent: nothing will work today
                        self.out_of_budget = True
                        self.fail("HTTP 429, daily budget spent")
                        return None
                    error = "HTTP 429"
                    self.pacer.pause(_retry_after(r))
                elif r.status_code >= 500:
                    error = "HTTP {}".format(r.status_code)
                else:  # 4xx other than 429: the request itself is wrong; retrying won't help
                    self.fail("HTTP {}".format(r.status_code))
                    return None
            if attempt < MAX_ATTEMPTS:
                self.stats["retries"] += 1
                await asyncio.sleep(min(60, 2 ** attempt) * (0.5 + random.random()))
        self.fail(error or "deadline")
        return None


NOT_FOUND = object()  # get(..., not_found=NOT_FOUND) returns it for a 404


def _retry_after(response):
    try:
        return min(MAX_RETRY_AFTER, max(1.0, float(response.headers.get("retry-after", 1))))
    except ValueError:  # an HTTP date: rare; a short pause and the backoff cover it
        return 1.0


def _id(openalex_id):
    return openalex_id.rsplit("/", 1)[-1]


def _adds_up(groups, total):
    """True when the groups' counts sum to `total` at every level: nothing was cut off (a group_by answer stops at
    200 groups, and its groups_count is capped at 200 too) and no key repeats."""
    keys = [g["key"] for g in groups]
    return len(set(keys)) == len(keys) and sum(g["count"] for g in groups) == total and all(
        _adds_up(g["groups"], g["count"]) for g in groups if g.get("groups") is not None)


async def resolve_ids(fetcher, venue_ids):
    """{source id: the id its works are filed under now (itself, the source it was merged into, or None if it is
    gone)}; None if a call failed. A merged source's works answer under the new id (17 Dec 2026: ~5% of Unsub's
    journal ids), so grouped answers are asked for, and read back, by these ids."""
    data = await fetcher.get("/sources", {"filter": "openalex:" + "|".join(venue_ids), "select": "id", "per_page": 200})
    if data is None or data["meta"]["count"] != len(data["results"]):
        return None
    current = {_id(r["id"]) for r in data["results"]}
    out = {}
    for venue_id in venue_ids:
        if venue_id in current:
            out[venue_id] = venue_id
            continue
        fetcher.stats["merged or gone ids looked up"] += 1
        one = await fetcher.get("/sources/" + venue_id, {"select": "id"}, not_found=NOT_FOUND)
        if one is NOT_FOUND:
            out[venue_id] = None
        elif one is None or not one.get("id"):
            return None
        else:
            out[venue_id] = _id(one["id"])
    return out


async def get_grouped(fetcher, resolved, filters, group_by):
    """{source id: its groups} for every id of `resolved` (from resolve_ids), from one call filtered to all of them
    and grouped by source first; [] for a source with no works. None if the call failed or the answer is off: counts
    that don't add up, a key we didn't ask for, or nothing at all for several journals (an empty answer once came back
    for a journal with works; such a batch is split and asked again)."""
    current = sorted({c for c in resolved.values() if c})
    out = {venue_id: [] for venue_id in resolved}
    if not current:
        return out
    data = await fetcher.get("/works", {"filter": "primary_location.source.id:{},{}".format("|".join(current), filters),
                                        "group_by": "primary_location.source.id," + group_by})
    if data is None:
        return None
    groups = data["group_by"]
    by_id = {_id(g["key"]): g["groups"] for g in groups}
    if (not _adds_up(groups, data["meta"]["count"]) or not set(by_id) <= set(current)
            or (not groups and len(current) > 1)):
        fetcher.stats["errors: answer off"] += 1
        return None
    for venue_id, now in resolved.items():
        out[venue_id] = by_id.get(now, [])
    return out


class FetchRun(object):
    """One job's whole fetch: runs fetch_batch for every batch, paced, and hands each batch's rows to on_rows."""

    def __init__(self, label, rps, max_hours=None, deadline=None):
        """Stops at `deadline` (time.monotonic()) if given, so a second pass can share the first one's, else
        `max_hours` from now."""
        self.label = label
        self.deadline = deadline if deadline is not None else time.monotonic() + max_hours * 3600
        self.rps = rps
        self.stats = Counter()
        self.failed = []  # journals not fetched: failed, or not reached before a stop
        self.stopped = None  # why the run stopped early, if it did

    def run(self, batches, fetch_batch, on_rows):
        self.total = len(batches)
        self.journals = sum(len(b) for b in batches)
        self.start = time.time()
        print("{}: fetching {} journals in {} batches at {:g} requests/s".format(
            self.label, self.journals, self.total, self.rps), flush=True)
        asyncio.run(self._run(batches, fetch_batch, on_rows))
        self.report()
        return self

    async def _run(self, batches, fetch_batch, on_rows):
        api_key = os.environ.get("OPENALEX_API_KEY")
        if not api_key:
            raise RuntimeError("OPENALEX_API_KEY is not set")
        deadline = self.deadline
        limits = httpx.Limits(max_connections=WINDOW, max_keepalive_connections=WINDOW)
        async with httpx.AsyncClient(base_url=API_URL, timeout=TIMEOUT, limits=limits, headers={
                "Authorization": "Bearer {}".format(api_key), "User-Agent": "unsub-jump-api"}) as client:
            fetcher = Fetcher(client, Pacer(self.rps), self.stats, deadline)
            finished = 0  # journals with a final outcome
            queue = iter(batches)
            halves = deque()  # failed batches split in two, tried before new ones
            pending = {}  # task -> batch
            last_success = time.monotonic()

            async def one(batch):
                try:
                    return await fetch_batch(fetcher, batch)
                except Exception as e:  # a parse bug for one batch must not end the run
                    self.stats["errors: parse {}".format(type(e).__name__)] += 1
                    return None

            def start_next():
                batch = None if self.stopped else (halves.popleft() if halves else next(queue, None))
                if batch is not None:
                    pending[asyncio.ensure_future(one(batch))] = batch

            for _ in range(WINDOW):
                start_next()
            done_batches = 0
            while pending:
                wake = min(deadline, last_success + NO_SUCCESS_SECONDS)
                done, _ = await asyncio.wait(list(pending), return_when=asyncio.FIRST_COMPLETED,
                                             timeout=max(0.0, wake - time.monotonic()))
                for task in done:
                    batch = pending.pop(task)
                    rows = task.result()
                    if rows is not None:
                        self.stats["batches fetched"] += 1
                        on_rows(batch, rows)
                        last_success = time.monotonic()
                        finished += len(batch)
                    elif len(batch) > 1 and not fetcher.out_of_budget:
                        self.stats["batches split"] += 1
                        halves.extend([batch[:len(batch) // 2], batch[len(batch) // 2:]])
                    else:
                        self.failed.extend(batch)
                        finished += len(batch)
                    done_batches += 1
                    if done_batches % max(1, self.total // 20) == 0:
                        self.progress(done_batches)
                if not self.stopped:
                    if fetcher.out_of_budget:
                        self.stopped = "the key's daily budget is spent"
                    elif time.monotonic() > deadline:
                        self.stopped = "deadline passed"
                    elif finished >= ABORT_MIN_JOURNALS and len(self.failed) > ABORT_FAILED_SHARE * finished:
                        self.stopped = "{} of the first {} journals failed".format(len(self.failed), finished)
                    elif time.monotonic() - last_success > NO_SUCCESS_SECONDS:
                        self.stopped = "nothing succeeded for {} min".format(NO_SUCCESS_SECONDS // 60)
                if self.stopped and pending:
                    for task, batch in pending.items():
                        task.cancel()
                        self.failed.extend(batch)
                    await asyncio.gather(*pending, return_exceptions=True)
                    pending.clear()
                for _ in range(len(done)):
                    start_next()
            if self.stopped:  # never reached: the caller keeps their previous rows
                for batch in list(halves) + list(queue):
                    self.failed.extend(batch)

    def progress(self, done_batches):
        elapsed = max(1.0, time.time() - self.start)
        print("{}: {} batches done ({} split), {} journals failed, {} calls ({:.1f}/s), {} 429s, {} retries, "
              "{:.0f} min".format(self.label, done_batches, self.stats["batches split"], len(self.failed),
                                  self.stats["calls"], self.stats["calls"] / elapsed, self.stats["429s"],
                                  self.stats["retries"], elapsed / 60), flush=True)

    def summary(self):
        elapsed = max(1.0, time.time() - self.start)
        notes = ", ".join("{} {}".format(v, k) for k, v in sorted(self.stats.items())
                          if k.startswith("errors: ") or k in ("batches split", "merged or gone ids looked up"))
        return ("{}: {} of {} journals fetched, {} not fetched{}; {} calls in {:.0f} min ({:.1f}/s), {} 429s, "
                "{} retries{}").format(
            self.label, self.journals - len(self.failed), self.journals, len(self.failed),
            " [stopped: {}]".format(self.stopped) if self.stopped else "", self.stats["calls"], elapsed / 60,
            self.stats["calls"] / elapsed, self.stats["429s"], self.stats["retries"], "; " + notes if notes else "")

    def report(self):
        line = self.summary()
        print(line, flush=True)
        if self.stopped or self.failed:
            alert(line, key=self.label + " failures")


def alert(message, key):
    """Report to Sentry as an error, grouped under `key` (a no-op when Sentry isn't set up, as on desk)."""
    if not ALERTS:
        print("(rehearsal: not sent to Sentry) " + message, flush=True)
        return
    try:
        import sentry_sdk
        sentry_sdk.capture_message(message, level="error", fingerprint=["unsub-openalex-fetch", key])
    except Exception as e:
        print("could not send to Sentry: {!r}".format(e), flush=True)
