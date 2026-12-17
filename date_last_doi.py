"""Each journal's most recent publication date, from the OpenAlex API, into openalex_date_last_doi (scheduled daily
05:00 UTC: `python date_last_doi.py --update`). openalex.py's daily recompute (08:00 UTC) flags a journal as
currently publishing when this date is under a year old.

One call a journal (the API can't give each of 100 journals its latest date in one call), paced and retried by
openalex_fetch.py. A journal whose call fails keeps yesterday's date (it used to get no date, and was flagged as not
publishing that day); the table is replaced in one transaction at the end (table_swap.py), so a crash leaves
yesterday's table in place (17 Dec 2026: one TLS error ended the run with 18,092 journals unfetched). Yesterday's
table is kept as openalex_date_last_doi_bak_yesterday (oxjob #3649).

    python date_last_doi.py --update
    python date_last_doi.py --update --rehearse --limit 2000     # 2,000 journals, then roll back
"""
import argparse
import datetime

from table_swap import add_run_args, check_run_args, fetch_and_replace, utc_now

TABLE = "openalex_date_last_doi"
COLUMNS = ["updated", "issn_l", "openalex_id", "date_last_doi"]
# Floors for replacing the table (a complete day: ~151K journals); also at least 80% of the live table.
MIN_ROWS = 130000
MIN_ISSN_LS = 130000
# Journals the API answers with no works at all (17 Dec 2026: 10,294 of 133,450); more than this share means the
# calls are answering wrongly, and the table is left as it was.
MAX_NO_DATE_SHARE = 0.25
# Journals not fetched 2.75 h after the 05:00 UTC start keep yesterday's date, before the 08:00 UTC recompute.
# A full run at 20 requests/s takes about 2.1 h.
MAX_HOURS = 2.75
RPS = 20  # requests/s; oa_tables 15 and num_papers 10 keep the three under the key's 50 if they ever overlap
# journals that had a date: re-asked if they come back without one
LIVE_KEYS_SQL = "select distinct trim(issn_l) from {table} where date_last_doi is not null"


async def fetch_batch(fetcher, batch):
    [(issn_l, venue_id)] = batch
    data = await fetcher.get("/works", {"filter": "primary_location.source.id:{}".format(venue_id),
                                        "sort": "publication_date:desc", "per_page": 1, "select": "publication_date"})
    if data is None:
        return None
    results, count = data.get("results"), (data.get("meta") or {}).get("count")
    if not isinstance(results, list) or type(count) is not int or count < 0 or len(results) != min(count, 1):
        fetcher.stats["errors: malformed answer"] += 1
        return None
    if count == 0:
        fetcher.stats["no works"] += 1  # no date, as before
        return [(utc_now(), issn_l, venue_id, None)]
    try:
        published = datetime.date.fromisoformat(data["results"][0]["publication_date"]).isoformat()
    except (KeyError, TypeError, ValueError):  # a work with a missing or odd date: keep yesterday's
        fetcher.stats["errors: bad publication_date"] += 1
        return None
    return [(utc_now(), issn_l, venue_id, published)]


def check(run):
    fetched = run.journals - len(run.failed)
    if fetched and run.stats["no works"] > MAX_NO_DATE_SHARE * fetched:
        raise RuntimeError("date_last_doi: {:,} of {:,} journals came back with no works; the table is unchanged"
                           .format(run.stats["no works"], fetched))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--update", help="Rebuild openalex_date_last_doi from OpenAlex", action="store_true", default=False)
    add_run_args(parser)
    args = parser.parse_args()
    check_run_args(parser, args)

    if args.update:
        fetch_and_replace("date_last_doi", TABLE, COLUMNS, fetch_batch, batch_size=1, max_hours=MAX_HOURS, rps=RPS,
                          min_rows=MIN_ROWS, min_issn_ls=MIN_ISSN_LS, backup=TABLE + "_bak_yesterday",
                          replace_backup=True, max_kept_days=3, live_keys_sql=LIVE_KEYS_SQL, row_key=lambda row: (row[1],) if row[3] else None, limit=args.limit,
                          rehearse=args.rehearse, check=check)
