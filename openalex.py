# coding: utf-8
import ast
import datetime
import argparse
import simplejson as json
from kids.cache import cache
from cached_property import cached_property
from time import time
from psycopg2 import sql
from psycopg2.extras import execute_values
from enum import Enum

from simplejson import JSONDecodeError

from app import db
from app import get_db_cursor
from util import elapsed
from util import chunks
from util import sql_bool
from util import sql_escape_string
from journalsdb_pricing import jdb_pricing
from jisc_utils import jisc_default_prices
from openalex_date_last_doi import OpenalexDateLastDOI

def safer_json_decode(json_str):
    try:
        return json.loads(json_str)
    except JSONDecodeError:
        return ast.literal_eval(json_str)


class OpenalexDBRaw(db.Model):
	__tablename__ = "openalex_journals"
	issn_l = db.Column(db.Text, primary_key=True)
	issn = db.Column(db.Text)
	display_name = db.Column(db.Text)
	is_oa = db.Column(db.Boolean)
	is_in_doaj = db.Column(db.Boolean)
	publisher = db.Column(db.Text)
	counts_by_year = db.Column(db.Text)
	x_concepts = db.Column(db.Text)
	updated_date = db.Column(db.DateTime)
	id = db.Column(db.Text)

	def __repr__(self):
		return "<{} ({}) '{}' {}>".format(self.__class__.__name__, self.issn_l, self.display_name, self.publisher)

class JournalMetadata(db.Model):
	__tablename__ = "openalex_computed"
	created = db.Column(db.DateTime)
	issn_l = db.Column(db.Text, primary_key=True)
	issns_string = db.Column(db.Text)
	title = db.Column(db.Text)
	publisher = db.Column(db.Text)
	is_current_subscription_journal = db.Column(db.Boolean)
	is_gold_journal_in_most_recent_year = db.Column(db.Boolean)
	is_currently_publishing = db.Column(db.Boolean)
	subscription_price_usd = db.Column(db.Numeric(asdecimal=False))
	subscription_price_gbp = db.Column(db.Numeric(asdecimal=False))
	apc_price_usd = db.Column(db.Numeric(asdecimal=False))
	apc_price_gbp = db.Column(db.Numeric(asdecimal=False))

	def __init__(self, journal_raw):
		self.now = datetime.datetime.utcnow()
		self.created = self.now.isoformat()
		for attr in ("issn_l", "publisher"):
			setattr(self, attr, getattr(journal_raw, attr))
		# Defensive: source data has been observed to contain trailing
		# whitespace on issn_l (e.g. '2754-2726 '), which creates duplicate
		# rows downstream because string equality treats them as distinct.
		if self.issn_l:
			self.issn_l = self.issn_l.strip()
		self.set_custom_fields()
		# journal_raw.issn is stored in openalex_journals as text. Many rows
		# are Python-repr style (single-quoted, e.g. "['0036-8075', ...]")
		# rather than valid JSON. The openalex_computed_flat materialized
		# view does json_array_length / json_extract_array_element_text on
		# this column, so non-JSON values caused the view refresh to fail
		# silently every rebuild (the get_db_cursor context manager
		# swallowed the error). Normalize to canonical JSON here.
		if journal_raw.issn:
			try:
				self.issns_string = json.dumps(safer_json_decode(journal_raw.issn))
			except Exception:
				self.issns_string = journal_raw.issn
		else:
			self.issns_string = None
		for attr in ("title","is_current_subscription_journal",):
			setter = getattr(self, "set_{}".format(attr))
			setter(journal_raw)
		self.set_subscription_prices()
		self.set_apc_prices()
		super(JournalMetadata, self).__init__()

	@cached_property
	def issns(self):
		return safer_json_decode(self.issns_string)

	@cached_property
	def display_issns(self):
		return ",".join(self.issns)

	@cached_property
	def display_issn_l(self):
		return "issn:{}".format(self.issn_l)

	@cached_property
	def is_hybrid(self):
		return not self.is_gold_journal_in_most_recent_year

	@cached_property
	def publisher_code(self):
		if self.publisher == "Elsevier":
			return "Elsevier"
		elif self.publisher == "Springer Nature":
			return "SpringerNature"
		elif self.publisher == "Wiley":
			return "Wiley"
		elif self.publisher == "SAGE":
			return "Sage"
		elif self.publisher == "Taylor & Francis":
			return "TaylorFrancis"
		return self.publisher

	def get_insert_list(self):
		return (
			self.created,
			self.issn_l,
			self.issns_string,
			sql_escape_string(self.title),
			sql_escape_string(self.publisher),
			sql_bool(self.is_current_subscription_journal),
			sql_bool(self.is_gold_journal_in_most_recent_year),
			sql_bool(self.is_currently_publishing),
			self.subscription_price_usd,
			self.subscription_price_gbp,
			self.apc_price_usd,
			self.apc_price_gbp,)

	@classmethod
	def get_insert_column_names(cls):
		return ["created",
				"issn_l",
				"issns_string",
				"title",
				"publisher",
				"is_current_subscription_journal",
				"is_gold_journal_in_most_recent_year",
				"is_currently_publishing",
				"subscription_price_usd",
				"subscription_price_gbp",
				"apc_price_usd",
				"apc_price_gbp",]

	def set_title(self, journal_raw):
		self.title = journal_raw.display_name

	def set_is_current_subscription_journal(self, journal_raw):
		self.set_is_currently_publishing(journal_raw)
		self.set_is_gold_journal_in_most_recent_year(journal_raw)
		self.set_subscription_prices()

		self.is_current_subscription_journal = True
		if not self.is_currently_publishing:
			self.is_current_subscription_journal = False
		if self.is_gold_journal_in_most_recent_year:
			self.is_current_subscription_journal = False

	def set_is_gold_journal_in_most_recent_year(self, journal_raw):
		self.is_gold_journal_in_most_recent_year = False
		if journal_raw.is_oa is not None or journal_raw.is_in_doaj is not None:
			self.is_gold_journal_in_most_recent_year = any([journal_raw.is_oa, journal_raw.is_in_doaj])

	def set_is_currently_publishing(self, journal_raw):
		self.is_currently_publishing = False

		# Signal 1: a recent DOI has been registered for this journal.
		match = last_dois_dict.get(self.issn_l)
		if match and match.date_last_doi:
			date_last_doi_as_date = datetime.datetime.strptime(match.date_last_doi, "%Y-%m-%d")
			if (self.now - date_last_doi_as_date).days < 365:
				self.is_currently_publishing = True

		# Signal 2: OpenAlex reports works in the current-or-previous year.
		# Previously this was an else-branch (never ran when last_dois_dict had
		# a stale entry) AND limited to this_year_ish() exactly. Both together
		# caused actively-publishing journals to be flagged as defunct: e.g.
		# Slavic Review, with hundreds of 2024 works but a typical lag before
		# 2025 entries appear in OpenAlex, was missed because this_year_ish()
		# returns 2025 in the first half of 2026. We relax to "this year or
		# last year" to align with Signal 1's 365-day window.
		if not self.is_currently_publishing and journal_raw.counts_by_year:
			dois = safer_json_decode(journal_raw.counts_by_year)
			threshold_year = this_year_ish() - 1
			for row in dois:
				if row.get('year', 0) >= threshold_year and row.get('works_count', 0) > 0:
					self.is_currently_publishing = True
					break

		# TODO: hack for Scientific American, take out when fixed in metadata
		if self.issn_l == '0036-8733':
			self.is_currently_publishing = True

	def set_subscription_prices(self):
		jdb = jdb_pricing().get(self.issn_l)
		if jdb:
			self.subscription_price_usd = jdb.subscription_price_usd
			self.subscription_price_gbp = jdb.subscription_price_gbp
	
	def set_apc_prices(self):
		jdb = jdb_pricing().get(self.issn_l)
		if jdb:
			self.apc_price_usd = jdb.apc_price_usd
			self.apc_price_gbp = jdb.apc_price_gbp

	def get_subscription_price(self, currency="USD", use_high_price_if_unknown=False):
		response = None
		if currency == "USD":
			if self.subscription_price_usd:
				response = float(self.subscription_price_usd)
		elif currency == "GBP":
			if self.subscription_price_gbp:
				response = float(self.subscription_price_gbp)

		if not response:
			if use_high_price_if_unknown and currency == "GBP":
				response = jisc_default_prices(self.publisher_code)
		
		return response

	def get_apc_price(self, currency="USD"):
		response = None
		if currency == "USD":
			if self.apc_price_usd:
				response = float(self.apc_price_usd)
		elif currency == "GBP":
			if self.apc_price_gbp:
				response = float(self.apc_price_gbp)
		return response

	def set_custom_fields(self):
		if self.issn_l in ['2058-5276']:
			self.publisher = 'Springer Nature'

	def __repr__(self):
		return "<{} ({}) '{}' {}>".format(self.__class__.__name__, self.issn_l, self.title, self.publisher)

class JournalConcepts(object):
	def __init__(self, journal_raw):
		self.created = datetime.datetime.utcnow().isoformat()
		self.issn_l = journal_raw.issn_l
		self.x_concepts = safer_json_decode(journal_raw.x_concepts)
		self.data = None
		self.set_data()
		super(JournalConcepts, self).__init__()

	@classmethod
	def get_insert_column_names(cls):
		return ["created",
				"issn_l",
				"concept",
				"level",
				"score",
				"openalex_url",
				"openalex_id",
				"wikidata_url",
				"wikidata_id"]

	def keys_map(self):
		return {v: i for i, v in enumerate(self.get_insert_column_names())}

	def set_data(self):
		if self.x_concepts:
			level_zero_one_concepts = list(filter(lambda x: x['level'] in (0,1), self.x_concepts))
			for concept in level_zero_one_concepts:
				concept['concept'] = concept.pop('display_name')
				concept['openalex_url'] = concept.pop('id')
				concept['openalex_id'] = concept['openalex_url'].split('/')[-1]
				concept['issn_l'] = self.issn_l
				concept['created'] = self.created
				concept['wikidata_url'] = concept.pop('wikidata')
				concept['wikidata_id'] = concept['wikidata_url'].split('/')[-1] if concept['wikidata_url'] else None
			res = [sorted(w.items(), key=lambda pair: self.keys_map()[pair[0]]) for w in level_zero_one_concepts]
			self.data = [tuple([z[1] for z in w]) for w in res]

	def __repr__(self):
		return "<{} ({})>".format(self.__class__.__name__, self.issn_l)

def this_year_ish():
	from dateutil.relativedelta import relativedelta
	now = datetime.datetime.now()
	current_year = int(now.strftime('%Y'))
	first_of_year = datetime.datetime(current_year, 1, 1) 
	diff = now - first_of_year
	# if it's less than 6 months after the new year, use the previous year
	if diff.days < 180:
		year = current_year - 1
	else:
		year = current_year
	return year

def recompute_journal_metadata():
	# Refresh openalex_journals from the API first (#3636): the flag below reads its counts_by_year, which
	# nothing else keeps current. A failed refresh is reported and the recompute goes on with the table as it is.
	# The module-level load at the bottom of this file left a read transaction open on db.session; close it before
	# the ~10 min refresh, and read afterwards on fresh connections, or Redshift would show the pre-refresh snapshot.
	try:
		db.session.remove()
	except Exception as e:
		print(f"closing the import-time session failed: {e!r}")
	try:
		from openalex_journals_refresh import refresh_openalex_journals
		refresh_openalex_journals()
	except Exception as e:
		import sentry_sdk
		sentry_sdk.capture_exception(e)
		print(f"openalex_journals refresh failed, recomputing from the table as it stands: {e!r}")

	db.engine.dispose()

	journals_raw = OpenalexDBRaw.query.all()
	print(f"retrieved {len(journals_raw)} records from openalex_journals")
	last_dois = OpenalexDateLastDOI.query.all()
	print(f"retrieved {len(last_dois)} records from openalex_date_last_doi")
	
	global last_dois_dict
	last_dois_dict = {}
	for x in last_dois:
		last_dois_dict[x.issn_l] = x

	from institution_metrics import transaction
	print("making backups")
	with transaction() as cursor:
		cursor.execute("drop table if exists openalex_computed_bak_yesterday;")
		cursor.execute("create table openalex_computed_bak_yesterday as (select * from openalex_computed);")
		cursor.execute("drop table if exists openalex_concepts_bak_yesterday;")
		cursor.execute("create table openalex_concepts_bak_yesterday as (select * from openalex_concepts);")

	new_computed_journals = []
	for journal_raw in journals_raw:
		new_journal_metadata = JournalMetadata(journal_raw)
		if new_journal_metadata.issns:
			new_computed_journals.append(new_journal_metadata)
	insert_values = [j.get_insert_list() for j in new_computed_journals]
	cols = JournalMetadata.get_insert_column_names()

	new_computed_concepts = []
	for journal_raw in journals_raw:
		new_journal_concept = JournalConcepts(journal_raw)
		new_computed_concepts.append(new_journal_concept)

	concept_insert_values_tmp = [j.data for j in new_computed_concepts]
	concept_insert_values = []
	for index, x in enumerate(concept_insert_values_tmp):
		if x:
			concept_insert_values.extend(x)
	concept_cols = JournalConcepts.get_insert_column_names()

	# Replace both tables in one transaction, on a connection that raises (get_db_cursor is autocommit and swallows
	# errors): scenarios keep reading yesterday's rows until the commit, and any failure leaves them in place (#3636).
	new_publishing = sum(1 for j in new_computed_journals if j.is_currently_publishing)
	del journals_raw, last_dois, new_computed_journals, new_computed_concepts, concept_insert_values_tmp
	db.session.remove()  # drops the ORM rows from the identity map and ends the read transaction
	print("now replacing openalex_computed and openalex_concepts")
	start_time = time()
	with transaction() as cursor:
		# the incident had every row present and the flag wrong: refuse a build that flags far more journals
		cursor.execute("select count(*) from openalex_computed where is_currently_publishing")
		old_publishing = cursor.fetchone()[0]
		if new_publishing < 0.9 * old_publishing:
			raise RuntimeError(f"only {new_publishing} journals currently publishing (now {old_publishing})")
		for table, table_cols, values, floor, page_size in (
				("openalex_computed", cols, insert_values, 0.95, 1000),
				("openalex_concepts", concept_cols, concept_insert_values, 0.9, 10000)):
			cursor.execute(f"select count(*) from {table}")
			old_count = cursor.fetchone()[0]
			if len(values) < floor * old_count:
				raise RuntimeError(f"{table}: only {len(values)} new rows (now {old_count})")
			cursor.execute(f"delete from {table}")
			qry = sql.SQL("INSERT INTO {} ({}) VALUES %s").format(
				sql.Identifier(table), sql.SQL(', ').join(map(sql.Identifier, table_cols)))
			execute_values(cursor, qry, values, page_size=page_size)
			cursor.execute(f"select count(*) from {table}")
			written = cursor.fetchone()[0]
			if written != len(values):
				raise RuntimeError(f"{table} got {written} of {len(values)} rows")

	print("now refreshing openalex_computed_flat view")
	with transaction() as cursor:
		cursor.connection.autocommit = True  # as before: these ran outside a transaction block
		cursor.execute("refresh materialized view openalex_computed_flat;")
		cursor.execute("analyze openalex_computed;")

	# print("adding sort key (issn_l) to openalex_concepts")
	# with get_db_cursor() as cursor:
	#     cursor.execute("alter table openalex_concepts alter sortkey(issn_l)")

	print("done writing to db, took {} seconds total".format(elapsed(start_time)))



print("loading all journal metadata...", end=' ')
start_time = time()
all_journal_metadata_list = JournalMetadata.query.all()
[db.session.expunge(my_journal_metadata) for my_journal_metadata in all_journal_metadata_list]
all_journal_metadata = dict(list(zip([journal_object.issn_l for journal_object in all_journal_metadata_list], all_journal_metadata_list)))
all_journal_metadata_flat = {}
for issn_l, journal_metadata in all_journal_metadata.items():
    for issn in journal_metadata.issns:
        all_journal_metadata_flat[issn] = journal_metadata
all_journal_metadata_flat.update(all_journal_metadata)  # own ISSN-L wins over another row's stale ISSN list (#3636)

# load issns from openalex_computed_flat
with get_db_cursor() as cursor:
	cursor.execute("select issn from openalex_computed_flat")
	rows = cursor.fetchall()

oa_issns = [w[0] for w in rows]

print("loaded all journal metadata in {} seconds.".format(elapsed(start_time)))


class MissingJournalMetadata(object):
	def __init__(self, issn_l):
		self.issn_l = issn_l
		# only print below if issn actually not known to openalex
		# in some cases we call this class with a subset of openalex ISSNs, leading to false positives
		if issn_l not in oa_issns:
			print("MissingJournalMetadata: missing {} from openalex: https://api.openalex.org/venues/issn:{}".format(issn_l, issn_l))
		super(MissingJournalMetadata, self).__init__()

	@cached_property
	def display_issn_l(self):
		return "issn:{}".format(self.issn_l)

	@cached_property
	def issns(self):
		return [self.issn_l]

	@cached_property
	def is_hybrid(self):
		return None

	@cached_property
	def display_issns(self):
		return ",".join(self.issns)

	@cached_property
	def title(self):
		return "Unrecognized Title"

	@cached_property
	def publisher(self):
		return "Unrecognized Publisher"

	def get_apc_price(self, currency):
		return None

	@cached_property
	def get_subscription_price(self, currency, use_high_price_if_unknown=False):
		return None

# python openalex.py --recompute
# heroku run --size=performance-l python openalex.py --recompute -r heroku
# heroku local:run python openalex.py --recompute
if __name__ == "__main__":

	parser = argparse.ArgumentParser()
	parser.add_argument("--recompute", help="Update journal metadata", action="store_true", default=False)
	parsed_args = parser.parse_args()

	if parsed_args.recompute:
		recompute_journal_metadata()
