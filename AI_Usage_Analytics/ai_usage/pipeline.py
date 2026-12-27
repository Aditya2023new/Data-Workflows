"""Delta persistence and PySpark cleaning for Databricks Runtime."""
from datetime import date, timedelta
import json
import re
import uuid
from pyspark.sql import functions as F
from .api import Account, ApiError, connector_for, utc_now, windows

BRONZE_SCHEMA = """tenant_id string, provider string, account_id string, source string,
window_start date, window_end date, run_id string, page_number int, received_at timestamp,
payload_json string"""
MEMBER_SCHEMA = """tenant_id string, provider string, account_id string, provider_user_id string,
email string, name string, is_service_account boolean, last_seen_at timestamp"""
FACT_INPUT_SCHEMA = """tenant_id string, provider string, account_id string, usage_date date,
source string, product string, model string, project_id string, api_key_id string,
actor_type string, actor_id string, provider_user_id string, input_tokens long, output_tokens long,
cache_read_tokens long, cache_write_tokens long, requests long, reported_total_tokens long, run_id string,
ingested_at timestamp"""
FACT_SCHEMA = FACT_INPUT_SCHEMA + ", total_tokens long, month_start date, fact_id string"
AUDIT_SCHEMA = """tenant_id string, provider string, account_id string, source string,
window_start date, window_end date, run_id string, started_at timestamp, finished_at timestamp,
status string, pages int, facts long, error string"""
COVERAGE_SCHEMA = """tenant_id string, provider string, account_id string, source string,
usage_date date, collected_at timestamp, run_id string"""
MAP_SCHEMA = """tenant_id string, provider string, account_id string, identity_type string,
identity_id string, employee_id string, employee_email string, employee_name string,
valid_from date, valid_to date"""
ROSTER_SCHEMA = """tenant_id string, month_start date, employee_id string,
employee_name string, employee_email string"""

def safe_id(value):
    if not re.fullmatch(r"[A-Za-z0-9_]+", value):
        raise ValueError("Catalog/schema must contain only letters, numbers and underscores")
    return "`" + value + "`"

def literal(value):
    if not re.fullmatch(r"[A-Za-z0-9_.-]+", value):
        raise ValueError("Unsafe tenant/provider/account/source identifier")
    return "'" + value + "'"

class Tables:
    def __init__(self, catalog, schema):
        self.namespace = safe_id(catalog) + "." + safe_id(schema)

    def __call__(self, name):
        return self.namespace + "." + safe_id(name)

    def setup(self, spark):
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {self.namespace}")
        for name, schema in {
            "bronze_usage_pages": BRONZE_SCHEMA,
            "silver_provider_users": MEMBER_SCHEMA,
            "silver_usage_daily": FACT_SCHEMA,
            "collection_audit": AUDIT_SCHEMA,
            "collection_coverage": COVERAGE_SCHEMA,
            "employee_identity_map": MAP_SCHEMA,
            "employee_month_roster": ROSTER_SCHEMA,
        }.items():
            spark.sql(f"CREATE TABLE IF NOT EXISTS {self(name)} ({schema}) USING DELTA")

def replace_slice(spark, df, table, predicate):
    """Complete snapshot replacement, not append or additive MERGE.
    If the new response is empty, delete the old slice instead of leaving stale totals.
    """
    if df.limit(1).count() == 0:
        spark.sql(f"DELETE FROM {table} WHERE {predicate}")
    else:
        (df.write.format("delta").mode("overwrite")
           .option("replaceWhere", predicate).saveAsTable(table))

def clean_facts(spark, rows, start, end):
    """Explicit typed schema; calculate common token metric and stable natural-grain ID."""
    df = spark.createDataFrame(rows, FACT_INPUT_SCHEMA)
    result = (df.withColumn("total_tokens", F.col("input_tokens") + F.col("output_tokens"))
              .withColumn("month_start", F.trunc("usage_date", "month")))
    dimensions = ["tenant_id", "provider", "account_id", "usage_date", "source", "product",
                  "model", "project_id", "api_key_id", "actor_type", "actor_id", "provider_user_id"]
    result = result.withColumn("fact_id", F.sha2(F.to_json(
        F.struct(*[F.col(c) for c in dimensions]), options={"ignoreNullFields": "false"}), 256))
    # Input/output required. Cache values null indicate not reported; never added twice.
    invalid = (F.col("usage_date").isNull() | (F.col("usage_date") < F.lit(start)) |
               (F.col("usage_date") >= F.lit(end)) |
               F.col("input_tokens").isNull() | F.col("output_tokens").isNull() |
               (F.col("input_tokens") < 0) |
               (F.col("output_tokens") < 0) | (F.col("requests") < 0) |
               (F.coalesce("cache_read_tokens", F.lit(0)) < 0) |
               (F.coalesce("cache_write_tokens", F.lit(0)) < 0) |
               (F.coalesce("cache_read_tokens", F.lit(0)) +
                F.coalesce("cache_write_tokens", F.lit(0)) > F.col("input_tokens")) |
               (F.col("reported_total_tokens").isNotNull() &
                (F.col("reported_total_tokens") != F.col("total_tokens"))))
    if result.filter(invalid).limit(1).count():
        raise ValueError("Invalid date/token arithmetic or provider total mismatch; inspect Bronze")
    if result.groupBy("fact_id").count().filter(F.col("count") > 1).limit(1).count():
        raise ValueError("Duplicate API grain across pages; abort rather than double-count")
    return result

def upsert_members(spark, tables, tenant, account, client):
    pages = client.member_pages()
    if pages is None:
        print(f"{account.provider}/{account.account_id}: member lookup disabled; use explicit identity mappings")
        return
    rows = []
    collected = utc_now()
    for page in pages:
        for m in client.parse_members(page):
            rows.append(dict(tenant_id=tenant, provider=account.provider, account_id=account.account_id,
                             **m, last_seen_at=collected))
    df = spark.createDataFrame(rows, MEMBER_SCHEMA)
    if df.groupBy("provider_user_id").count().filter("count > 1").limit(1).count():
        raise ValueError("Duplicate member ID; refusing ambiguous directory update")
    # Preserve previously observed users who leave the organization for historical attribution.
    temp = "member_stage_" + uuid.uuid4().hex
    df.createOrReplaceTempView(temp)
    try:
        spark.sql(f"""MERGE INTO {tables("silver_provider_users")} t USING {temp} s
          ON t.tenant_id=s.tenant_id AND t.provider=s.provider AND t.account_id=s.account_id
             AND t.provider_user_id=s.provider_user_id
          WHEN MATCHED THEN UPDATE SET *
          WHEN NOT MATCHED THEN INSERT *""")
    finally:
        spark.catalog.dropTempView(temp)

def ingest_window(spark, tables, tenant, account, client, source, start, end, run_id):
    started = utc_now()
    pages, rows, n_pages = [], [], 0
    common = dict(tenant_id=tenant, provider=account.provider, account_id=account.account_id)
    def audit(status, error=None):
        entry = dict(**common, source=source, window_start=start, window_end=end, run_id=run_id,
                     started_at=started, finished_at=utc_now(), status=status,
                     pages=n_pages, facts=len(rows), error=error)
        spark.createDataFrame([entry], AUDIT_SCHEMA).write.format("delta").mode("append").saveAsTable(tables("collection_audit"))

    try:
        # Fetch every page before modifying Silver. Keep the raw payload in Bronze for replay/debugging.
        for n_pages, page in enumerate(client.usage_pages(source, start, end), 1):
            pages.append(dict(**common, source=source, window_start=start, window_end=end,
                              run_id=run_id, page_number=n_pages, received_at=utc_now(),
                              payload_json=json.dumps(page, separators=(",", ":"))))
        if not pages:
            raise ValueError("No API response pages received")
        spark.createDataFrame(pages, BRONZE_SCHEMA).write.format("delta").mode("append").saveAsTable(tables("bronze_usage_pages"))
        for raw in pages:
            for row in client.parse_usage(source, json.loads(raw["payload_json"])):
                rows.append(dict(**common, **row, run_id=run_id, ingested_at=started))
        cleaned = clean_facts(spark, rows, start, end)
        predicate = (f"tenant_id={literal(tenant)} AND provider={literal(account.provider)} "
                     f"AND account_id={literal(account.account_id)} AND source={literal(source)} "
                     f"AND usage_date >= DATE '{start.isoformat()}' AND usage_date < DATE '{end.isoformat()}'")
        replace_slice(spark, cleaned, tables("silver_usage_daily"), predicate)
        # A successfully queried day can have zero usage. Coverage is separate from the usage facts.
        coverage = [dict(**common, source=source, usage_date=start+timedelta(days=i),
                         collected_at=utc_now(), run_id=run_id) for i in range((end-start).days)]
        replace_slice(spark, spark.createDataFrame(coverage, COVERAGE_SCHEMA),
                      tables("collection_coverage"), predicate)
        audit("SUCCESS")
        print(f"{account.provider}/{account.account_id} {source} [{start}, {end}): {len(rows):,} facts / {n_pages} page(s)")
    except Exception as exc:
        # Response bodies and secrets are never logged. Audit write may also fail if storage is unavailable.
        message = str(exc) if isinstance(exc, ApiError) else type(exc).__name__
        try:
            audit("FAILED", message[:250])
        except Exception:
            print("Could not persist failure audit")
        raise

def run_pipeline(spark, tables, tenant, accounts, start, end, get_secret=None,
                 chunk_days=7, max_pages=100, connector_factory=None):
    """Job entry point. Configure Databricks Job concurrency = 1 for this target schema."""
    literal(tenant)
    if len({(a.provider, a.account_id) for a in accounts}) != len(accounts) or not accounts:
        raise ValueError("Select unique provider/account pairs")
    if start >= end or end > utc_now().date():
        raise ValueError("Use complete UTC dates; end is exclusive and cannot exceed today UTC")
    if not 1 <= chunk_days <= 31 or not 1 <= max_pages <= 1000:
        raise ValueError("Expected 1..31 chunk_days and 1..1000 max_pages")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    tables.setup(spark)
    run_id = uuid.uuid4().hex
    failures = []
    # Independent providers continue; notebook/job fails if any provider or window failed.
    # A failed window never intentionally replaces its previous Silver snapshot.
    for account in accounts:
        try:
            client = connector_factory(account) if connector_factory else connector_for(account, get_secret, max_pages)
            upsert_members(spark, tables, tenant, account, client)
            for source in client.sources():
                for a, b in windows(start, end, chunk_days):
                    ingest_window(spark, tables, tenant, account, client, source, a, b, run_id)
        except Exception as exc:
            safe_message = str(exc) if isinstance(exc, ApiError) else type(exc).__name__
            print(f"FAILED {account.provider}/{account.account_id}: {safe_message}")
            failures.append(f"{account.provider}/{account.account_id}: {safe_message}")
    if failures:
        raise RuntimeError(f"Run {run_id} incomplete. See collection_audit; " + "; ".join(failures))
    print(f"Run {run_id} successful")
    return run_id
