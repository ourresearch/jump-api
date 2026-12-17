"""Weekly open-access counts per journal, from the OpenAlex API (scheduled Mondays 23:15 UTC:
`python oa_tables.py --update --truncate --update_tables`).

--update rebuilds jump_oa_all_vars: per journal, year (2010 on), OA status (gold, green, bronze, hybrid) and
with_submitted (all works, or only works without an OA submitted version), the number of works. Two API calls per
100 journals, grouped by source, year and OA status (until Dec 2026: 8 calls a journal, ~1.5M a week, a third
answered 429 and dropped), paced and retried by openalex_fetch.py; a journal whose calls fail keeps last week's rows,
and the table is replaced in one transaction at the end (table_swap.py), so a bad night leaves last week's data in
place (oxjob #3649).
--update_tables then rebuilds the four jump_oa_* tables common_data.py packs for the app (07:00 UTC daily), in one
transaction, also keeping a dated copy of each.

    python oa_tables.py --update --truncate --update_tables
    python oa_tables.py --update --update_tables --rehearse --limit 2000     # 2,000 journals, then roll back
"""
import argparse
import datetime
from statistics import mean

from openalex_fetch import get_grouped, resolve_ids
from table_swap import (RowWriter, add_run_args, backup_table, check_run_args, copy_csv, fetch_and_replace,
                        transaction, utc_now)

TABLE = "jump_oa_all_vars"
COLUMNS = ["updated", "venue_id", "issn_l", "fresh_oa_status", "year_int", "count", "with_submitted"]
OA_STATUSES = ["gold", "green", "bronze", "hybrid"]
KNOWN_STATUSES = set(OA_STATUSES) | {"closed", "diamond"}  # an unknown one means the API changed: fail loudly
FIRST_YEAR = 2010
LAST_YEAR = datetime.datetime.utcnow().year  # once per run, so a run over New Year asks one range throughout
RPS = 15  # requests/s; num_papers 10 and date_last_doi 20 keep the three under the key's 50 if they ever overlap
# Floors for replacing jump_oa_all_vars: ~85% of the first complete build (17 Dec 2026: 1,874,704 rows for 81,299
# ISSN-Ls; the old builds, which dropped failed calls, had 1.1M for 66K). Also at least 80% of the live table.
MIN_ROWS = 1600000
MIN_ISSN_LS = 70000
# Journals not fetched 6.5 h after the 23:15 UTC start keep last week's rows, so the build is in place before
# common_data.py packs it at 07:00 UTC.
MAX_HOURS = 6.5
# a journal's data, by variant: re-asked if a variant it had comes back empty
LIVE_KEYS_SQL = "select distinct trim(issn_l), with_submitted from {table}"

BACKUP_DATE = datetime.datetime.utcnow().strftime('%Y_%m_%d')

DERIVED_COLUMNS = ["updated", "venue_id", "issn_l", "fresh_oa_status", "year_int", "count", "adjusted"]
tables_with_bronze = {
    "jump_oa_with_submitted_with_bronze": "with_submitted",
    "jump_oa_no_submitted_with_bronze": "not with_submitted",
}
tables_no_bronze = {
    "jump_oa_with_submitted_no_bronze": "jump_oa_with_submitted_with_bronze",
    "jump_oa_no_submitted_no_bronze": "jump_oa_no_submitted_with_bronze",
}


def year_count(rws, year):
    return list(filter(lambda x: x['year_int'] == year, rws))[0]['count']


def mean_of_two_years(year_1, year_2):
    val_mean = mean([year_1, year_2])
    return round(val_mean)


def correct_2020(lst):
    """
    returns only the data thats changed. if none changed, an empty
    """
    colors = list(set([w['fresh_oa_status'] for w in lst]))
    fixed_data = []
    for color in colors:
        subset_2020 = []
        subset = list(filter(lambda x: x['fresh_oa_status'] == color, lst))
        years = set([w['year_int'] for w in subset if w['year_int'] in range(2019, 2022)])
        if 2020 not in years:
            fixed_data.append(subset_2020)
            continue

        subset_2020 = list(filter(lambda x: x['year_int'] == 2020, subset))[0]
        changed = False

        if set([2019, 2020, 2021]) == years:
            subset_2020['count'] = mean_of_two_years(year_count(subset, 2019), year_count(subset, 2021))
            changed = True
        elif set([2019, 2020]) == years:
            subset_2020['count'] = year_count(subset, 2019)
            changed = True
        elif set([2020, 2021]) == years:
            subset_2020['count'] = year_count(subset, 2021)
            changed = True
        elif set([2020]) == years:
            subset_2020['count'] = None
            changed = True

        if changed:
            subset_2020['adjusted'] = True
            subset_2020['updated'] = datetime.datetime.utcnow()

        fixed_data.append(subset_2020)

    fixed_dicts = [dict(w) for w in fixed_data if w]
    return fixed_dicts


async def fetch_batch(fetcher, batch):
    """Rows for a batch of (issn_l, venue_id) journals, or None if a call failed or the answers disagree."""
    resolved = await resolve_ids(fetcher, [venue_id for _, venue_id in batch])
    if resolved is None:
        return None
    filters = "publication_year:{}-{}".format(FIRST_YEAR, LAST_YEAR)
    counts = {}  # (venue_id, year, status, with_submitted) -> works
    for with_submitted, extra in ((True, ""), (False, ",has_oa_submitted_version:false")):
        by_journal = await get_grouped(fetcher, resolved, filters + extra, "publication_year,oa_status")
        if by_journal is None:
            return None
        for venue_id, years in by_journal.items():
            for year in years:
                for status in year["groups"]:
                    if status["key"] not in KNOWN_STATUSES:
                        fetcher.stats["errors: unknown OA status " + status["key"]] += 1
                        return None
                    counts[(venue_id, int(year["key"]), status["key"], with_submitted)] = status["count"]
    for (venue_id, year, status, with_submitted), n in counts.items():
        if not with_submitted and n > counts.get((venue_id, year, status, True), 0):
            fetcher.stats["errors: works without a submitted version outnumber all works"] += 1
            return None
    updated = utc_now()
    return [(updated, venue_id, issn_l, status, year, n, with_submitted)
            for issn_l, venue_id in batch
            for (v, year, status, with_submitted), n in counts.items()
            if v == venue_id and status in OA_STATUSES and n]


def corrected_2020_rows(cur, table):
    """The 2020 rows of `table`, corrected by correct_2020() (which reads only 2019-2021)."""
    cur.execute("select {} from {} where year_int between 2019 and 2021".format(", ".join(DERIVED_COLUMNS), table))
    by_issn_l = {}
    for row in cur.fetchall():
        record = dict(zip(DERIVED_COLUMNS, row))
        by_issn_l.setdefault(record["issn_l"].strip(), []).append(record)
    out = []
    for issn_l, records in by_issn_l.items():
        for record in correct_2020(records):
            if record["count"] is not None:
                record["issn_l"] = issn_l
                out.append(tuple(record[c] for c in DERIVED_COLUMNS))
    return out


def rebuild_derived(cur, floors=True):
    """Rebuild the four tables common_data.py reads from jump_oa_all_vars, inside the caller's transaction (so readers
    never see them empty or half built, and any error leaves them as they were), keeping a dated copy of each."""
    columns = ", ".join(DERIVED_COLUMNS)
    for table in list(tables_with_bronze) + list(tables_no_bronze):
        backup_table(cur, table, "{}_{}".format(table, BACKUP_DATE))
    for table, where in tables_with_bronze.items():
        cur.execute("select count(*) from {}".format(table))
        before = cur.fetchone()[0]
        cur.execute("delete from {}".format(table))
        cur.execute("""insert into {} ({}) select sysdate, venue_id, issn_l, fresh_oa_status, year_int, count,
                       false from {} where {}""".format(table, columns, TABLE, where))
        inserted = cur.rowcount
        rows = corrected_2020_rows(cur, table)
        cur.execute("delete from {} where year_int = 2020".format(table))
        with RowWriter() as out:
            out.writerows(rows)
            out.close()
            copy_csv(cur, table, DERIVED_COLUMNS, out.path)
        _check_rows(cur, table, before, floors, "{:,} inserted, {:,} corrected 2020 rows".format(inserted, len(rows)))
    for table, source in tables_no_bronze.items():
        cur.execute("select count(*) from {}".format(table))
        before = cur.fetchone()[0]
        cur.execute("delete from {}".format(table))
        cur.execute("insert into {0} ({1}) select {1} from {2} where fresh_oa_status != 'bronze'".format(
            table, columns, source))
        _check_rows(cur, table, before, floors, "")


def _check_rows(cur, table, before, floors, note):
    cur.execute("select count(*) from {}".format(table))
    after = cur.fetchone()[0]
    print("{}: {:,} rows (before {:,}) {}".format(table, after, before, note), flush=True)
    if floors and after < 0.8 * before:
        raise RuntimeError("{}: {:,} rows, under 80% of the {:,} before; nothing changed".format(table, after, before))


def update_derived_tables(rehearse=False):
    with transaction(rehearse) as cur:
        rebuild_derived(cur)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--update", help="Rebuild jump_oa_all_vars from OpenAlex", action="store_true", default=False)
    parser.add_argument("--truncate", help="Accepted for the scheduler; every --update replaces the whole table",
                        action="store_true", default=False)
    parser.add_argument("--update_tables", help="Rebuild the jump_oa_* tables from jump_oa_all_vars",
                        action="store_true", default=False)
    add_run_args(parser)
    args = parser.parse_args()
    check_run_args(parser, args)

    if args.update:  # with --update_tables, the derived tables are rebuilt in the same transaction
        fetch_and_replace("oa_tables", TABLE, COLUMNS, fetch_batch, batch_size=100, max_hours=MAX_HOURS, rps=RPS,
                          min_rows=MIN_ROWS, min_issn_ls=MIN_ISSN_LS, backup="{}_backup_{}".format(TABLE, BACKUP_DATE),
                          replace_backup=False, max_kept_days=15, live_keys_sql=LIVE_KEYS_SQL, row_key=lambda row: (row[2], row[6]), limit=args.limit,
                          rehearse=args.rehearse,
                          after=(lambda cur: rebuild_derived(cur, floors=not args.limit)) if args.update_tables else None)
    elif args.update_tables:
        update_derived_tables(args.rehearse)
