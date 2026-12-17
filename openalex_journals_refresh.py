# coding: utf-8
"""Refresh openalex_journals, Unsub's copy of OpenAlex's sources, in full from the sources API (oxjob #3636).

Why: the old sync (openalex_sources_to_unsub.py) asked only for sources whose record changed yesterday, which
never refreshes counts_by_year, and it crashed on x_concepts once the API dropped that field. The table went stale
(newest row Oct 2025, many from 2024), so JournalMetadata.set_is_currently_publishing saw no 2025+ works and flagged
active journals (Physics Letters A, Cell, ...) as not currently publishing.

Pages every source that has an ISSN-L (about 196K in Dec 2026, ~1,000 list calls), loads them into a temp table,
then in one transaction updates the rows whose ISSN-L matches: counts_by_year, title and updated_date only. Refuses to
write (and leaves the table as it was) when the fetch looks incomplete or malformed: fewer sources than the API's own
count, too few matching rows, or too few with recent works. Keeps yesterday's table as openalex_journals_bak_yesterday.

Left as they were on purpose (#3636), each a change to customers' numbers that needs its own check first:
- is_oa / is_in_doaj: fresh values would turn ~20K journals gold (1.5K of them in customers' COUNTER uploads) and
  drop them from scenarios.
- issn: a changed ISSN list changes how COUNTER rows map to journals (openalex_computed_flat).
- publisher (even empty ones): publisher_code() keys default Jisc prices on exact names.
- id (source id): date_last_doi.py and oa_tables.py query works by it.
- x_concepts: the API no longer returns it.

shortcut: updates only; sources the table lacks (about 53K new since 2024) are not inserted, because every journal
in the table also costs a daily last-DOI call and 8 weekly OA calls on Unsub's API key (#3636 follow-up).

Run on its own:  python openalex_journals_refresh.py [--dry-run]
Called by openalex.recompute_journal_metadata() before every recompute.
"""
import argparse
import datetime
import json
import os
import random
import time

import psycopg2
import requests
from psycopg2.extras import execute_values

from institution_metrics import transaction  # a raising, non-autocommit Redshift connection per transaction

SOURCES_URL = "https://api.openalex.org/sources"
SELECT = "issn_l,display_name,counts_by_year,updated_date,works_count"  # works_count picks one source per ISSN-L
MIN_SOURCES = 150000
# openalex_computed (built from this table) has title varchar(512); one oversized value fails a whole insert page
# there, so cap it here, in bytes.
MAX_TITLE_BYTES = 512

UPDATE_SQL = """
    update openalex_journals set
        counts_by_year = coalesce(s.counts_by_year, openalex_journals.counts_by_year),
        display_name = coalesce(s.display_name, openalex_journals.display_name),
        updated_date = s.updated_date
    from openalex_journals_stage s
    where trim(openalex_journals.issn_l) = s.issn_l
"""
# Floors for a refresh to be written (Dec 2026: 196,058 fetched, 147,538 rows matched, 130,996 with 2026 works).
MIN_MATCHED_ROWS = 135000
MIN_RECENT_ROWS = 110000  # rows of the table with works in the current or previous year after the update (130,996)
MIN_RECENT_SHARE = 0.5  # share (measured 0.64, Dec 2026) of fetched sources with works in the current or previous year

COLUMNS = ["issn_l", "display_name", "counts_by_year", "updated_date"]


def _clip_bytes(text, max_bytes):
    if text is None:
        return None
    encoded = text.encode("utf-8")
    if len(encoded) <= max_bytes:
        return text
    return encoded[:max_bytes].decode("utf-8", errors="ignore")


def source_to_row(source):
    issn_l = (source.get("issn_l") or "").strip()
    raw = source.get("counts_by_year")
    if isinstance(raw, list) and all(
            isinstance(c, dict) and isinstance(c.get("year"), int) and isinstance(c.get("works_count"), int)
            for c in raw):
        counts = json.dumps([
            {"year": c["year"], "works_count": c["works_count"], "cited_by_count": c.get("cited_by_count") or 0}
            for c in raw
        ])
    else:
        counts = None  # missing or malformed: keep the table's value
    return (
        issn_l,
        _clip_bytes(source.get("display_name"), MAX_TITLE_BYTES) or None,  # never blank a title
        counts,
        source.get("updated_date"),
    )


def _get_page(session, api_key, cursor, per_page, max_tries=6):
    params = {"filter": "issn_l:!null", "select": SELECT, "per-page": per_page, "cursor": cursor}
    headers = {"Authorization": "Bearer {}".format(api_key)} if api_key else {}
    last_error = None
    for attempt in range(max_tries):
        try:
            r = session.get(SOURCES_URL, params=params, headers=headers, timeout=120)
            if r.status_code == 200:
                return r.json()
            last_error = "HTTP {}: {}".format(r.status_code, r.text[:300])
            if r.status_code != 429 and r.status_code < 500:
                break
        except (requests.RequestException, ValueError) as e:
            last_error = repr(e)
        time.sleep(min(60, 2 ** attempt) + random.random())
    raise RuntimeError("sources API page failed after retries: {}".format(last_error))


def fetch_all_sources(api_key, per_page=200, progress_every=100):
    """Every source with an ISSN-L, as table rows, one per ISSN-L (the source with the most works wins a tie).

    shortcut: holds every row in memory (~300 MB for 196K sources, Dec 2026); stream pages into the stage table
    instead if this ever runs on a dyno smaller than Performance-M.
    """
    session = requests.Session()
    best = {}  # issn_l -> (works_count, row)
    cursor = "*"
    pages = 0
    fetched = 0
    api_count = None
    start = time.time()
    while cursor:
        data = _get_page(session, api_key, cursor, per_page)
        results = data.get("results") or []
        fetched += len(results)
        if api_count is None:
            api_count = data.get("meta", {}).get("count")
        for source in results:
            row = source_to_row(source)
            if not row[0]:
                continue
            works = source.get("works_count") or 0
            if row[0] not in best or works > best[row[0]][0]:
                best[row[0]] = (works, row)
        pages += 1
        if pages % progress_every == 0:
            print("openalex_journals refresh: {} pages, {} ISSN-Ls, {:.0f}s".format(pages, len(best), time.time() - start))
        cursor = data.get("meta", {}).get("next_cursor") if results else None
    print("openalex_journals refresh: fetched {} sources ({} ISSN-Ls) of the API's {}, {} pages, {:.0f}s".format(
        fetched, len(best), api_count, pages, time.time() - start))
    if not api_count or fetched < 0.99 * api_count:
        raise RuntimeError("incomplete fetch: {} of {} sources".format(fetched, api_count))
    return [row for _, row in best.values()]


def check_rows(rows):
    """Refuse a fetch that is too small or whose counts look wrong (an API field change broke the old sync)."""
    if len(rows) < MIN_SOURCES:
        raise RuntimeError("only {} sources from the API (minimum {})".format(len(rows), MIN_SOURCES))
    year = datetime.datetime.utcnow().year
    recent = sum(1 for r in rows if r[2] and any(
        c["year"] >= year - 1 and c["works_count"] > 0 for c in json.loads(r[2])))
    if recent < MIN_RECENT_SHARE * len(rows):
        raise RuntimeError("only {} of {} sources have works in {} or {}".format(recent, len(rows), year - 1, year))


def write_rows(rows):
    """Back up the table, then update the rows whose ISSN-L matches, in one transaction; any error rolls back."""
    with transaction() as cur:
        cur.execute("drop table if exists openalex_journals_bak_yesterday")
        cur.execute("create table openalex_journals_bak_yesterday as (select * from openalex_journals)")
    with transaction() as cur:
        cur.execute("create temp table openalex_journals_stage (like openalex_journals)")
        execute_values(cur, "insert into openalex_journals_stage ({}) values %s".format(", ".join(COLUMNS)),
                       rows, page_size=1000)
        cur.execute(UPDATE_SQL)
        updated = cur.rowcount
        if updated < MIN_MATCHED_ROWS:
            raise RuntimeError("only {} rows matched (minimum {})".format(updated, MIN_MATCHED_ROWS))
        year = datetime.datetime.utcnow().year
        cur.execute("select count(*) from openalex_journals where counts_by_year like %s or counts_by_year like %s",
                    ('%"year": {}%'.format(year), '%"year": {}%'.format(year - 1)))
        recent_rows = cur.fetchone()[0]
        if recent_rows < MIN_RECENT_ROWS:
            raise RuntimeError("only {} rows with works in {} or {} (minimum {})".format(
                recent_rows, year - 1, year, MIN_RECENT_ROWS))
    print("openalex_journals refresh: updated {} rows".format(updated))
    return updated

def refresh_openalex_journals(api_key=None, dry_run=False):
    api_key = api_key or os.environ.get("OPENALEX_API_KEY")
    if not api_key:
        raise RuntimeError("OPENALEX_API_KEY is not set")
    rows = fetch_all_sources(api_key)
    check_rows(rows)
    if dry_run:
        return rows
    return write_rows(rows)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true", help="fetch only; write nothing")
    args = parser.parse_args()
    import sentry_setup  # noqa: F401  report a failed run (#1685)
    result = refresh_openalex_journals(dry_run=args.dry_run)
    if args.dry_run:
        print("dry run: {} rows fetched, nothing written".format(len(result)))
