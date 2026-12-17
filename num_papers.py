"""Works per journal per year, from the OpenAlex API, into jump_num_papers_oa (scheduled daily 03:00 UTC:
`python num_papers.py --update --truncate --per_async_chunk=50`); common_data.py packs it for the app at 07:00 UTC.

One API call per 100 journals, grouped by source and year (until Dec 2026: one call a journal, ~151K a day), paced
and retried by openalex_fetch.py; a journal whose call fails keeps yesterday's rows, and the table is replaced in one
transaction at the end (table_swap.py), keeping yesterday's table as jump_num_papers_oa_bak_yesterday (oxjob #3649).
Years before 1900 are left out: a grouped answer stops at 200 years a journal, and the app reads 2014 on.

    python num_papers.py --update
    python num_papers.py --update --rehearse --limit 2000     # 2,000 journals, then roll back
"""
import argparse

from openalex_fetch import get_grouped, resolve_ids
from table_swap import add_run_args, check_run_args, fetch_and_replace, utc_now

TABLE = "jump_num_papers_oa"
COLUMNS = ["updated", "venue_id", "issn_l", "year", "num_papers"]
# Floors for replacing the table (17 Dec 2026: 2,218,351 rows for 141,214 ISSN-Ls); also at least 80% of the live table.
MIN_ROWS = 1800000
MIN_ISSN_LS = 120000
# Journals not fetched 3.5 h after the 03:00 UTC start keep yesterday's rows, before the 07:00 UTC pack.
MAX_HOURS = 3.5
RPS = 10  # requests/s; oa_tables 15 and date_last_doi 20 keep the three under the key's 50 if they ever overlap
LIVE_KEYS_SQL = "select distinct trim(issn_l) from {table}"  # journals with data: re-asked if they come back empty


async def fetch_batch(fetcher, batch):
    """Rows for a batch of (issn_l, venue_id) journals, or None if a call failed."""
    resolved = await resolve_ids(fetcher, [venue_id for _, venue_id in batch])
    by_journal = resolved and await get_grouped(fetcher, resolved, "publication_year:>1899", "publication_year")
    if by_journal is None:
        return None
    updated = utc_now()
    return [(updated, venue_id, issn_l, int(year["key"]), year["count"])
            for issn_l, venue_id in batch for year in by_journal[venue_id]]


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--update", help="Rebuild jump_num_papers_oa from OpenAlex", action="store_true", default=False)
    parser.add_argument("--truncate", help="Accepted for the scheduler; every --update replaces the whole table",
                        action="store_true", default=False)
    parser.add_argument("--per_async_chunk", help="Accepted for the scheduler; unused")
    add_run_args(parser)
    args = parser.parse_args()
    check_run_args(parser, args)

    if args.update:
        fetch_and_replace("num_papers", TABLE, COLUMNS, fetch_batch, batch_size=100, max_hours=MAX_HOURS, rps=RPS,
                          min_rows=MIN_ROWS, min_issn_ls=MIN_ISSN_LS, backup=TABLE + "_bak_yesterday",
                          replace_backup=True, max_kept_days=3, live_keys_sql=LIVE_KEYS_SQL, row_key=lambda row: (row[2],), limit=args.limit,
                          rehearse=args.rehearse)
