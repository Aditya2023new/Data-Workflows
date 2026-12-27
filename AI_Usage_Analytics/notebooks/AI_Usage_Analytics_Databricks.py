# Databricks notebook source
# MAGIC %md
# MAGIC # AI Usage Analytics — OpenAI and Anthropic
# MAGIC **Employee-level token analytics using Python, PySpark and Delta Lake.**
# MAGIC
# MAGIC Run with `mode=demo` first; no API credentials are required. Select an existing writable catalog, attach Databricks compute, and **Run all**.
# MAGIC
# MAGIC Data flow: Provider Admin APIs → Bronze JSON → Silver daily facts + provider users → identity attribution → Gold monthly usage views.
# MAGIC
# MAGIC OpenAI covers API completions, embeddings and moderations, not ChatGPT seat messages. Claude covers the new Usage & Cost Analytics beta; Enterprise requires a read:analytics key. Only actual users or explicitly approved dedicated key mappings are attributed. Shared/system usage stays separate.
# MAGIC
# MAGIC Live mode needs secret scope/key names (not API keys in widgets). All dates are UTC; start inclusive, end exclusive. Review README in the complete project for setup, limits and security.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. API connectors
# MAGIC HTTP retry, pagination, daily windows, provider-specific payload parsing and connector interface.

# COMMAND ----------

"""Provider connectors and parsing; no Spark dependencies or third-party packages."""
from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
import json
import random
import re
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, build_opener, HTTPRedirectHandler

UTC = timezone.utc

def utc_now():
    return datetime.now(UTC)

def iso_day(value):
    return value.isoformat() + "T00:00:00Z"

def unix_day(value):
    return int(datetime.combine(value, datetime.min.time(), tzinfo=UTC).timestamp())

def windows(start, end, days=7):
    """Inclusive start, exclusive end; UTC calendar days."""
    if not 1 <= days <= 31 or start >= end:
        raise ValueError("Require start < end and 1 <= chunk_days <= 31")
    while start < end:
        stop = min(start + timedelta(days=days), end)
        yield start, stop
        start = stop

def count_value(obj, field, optional=False):
    """Fail on schema changes; never silently coerce missing required metrics to zero."""
    value = obj.get(field)
    if value is None and optional:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"Missing or invalid count: {field}")
    return value

def bucket_day(start, end, unix=False):
    parse = (lambda t: datetime.fromtimestamp(t, UTC)) if unix else (
        lambda t: datetime.fromisoformat(t.replace("Z", "+00:00")).astimezone(UTC))
    a, b = parse(start), parse(end)
    if a.time() != datetime.min.time() or b-a != timedelta(days=1):
        raise ValueError("Unexpected non-daily UTC bucket")
    return a.date()

class ApiError(RuntimeError):
    """Safe error string: never includes credentials, response body or URL query."""

class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None

class JsonHttp:
    def __init__(self, base_url, headers, attempts=5, timeout=60, max_pages=100):
        self.base_url, self.headers = base_url, headers
        self.attempts, self.timeout, self.max_pages = attempts, timeout, max_pages
        self.opener = build_opener(NoRedirect())

    def get(self, path, params):
        url = self.base_url + path + "?" + urlencode(params, doseq=True)
        for attempt in range(self.attempts):
            req = Request(url, headers={"Accept": "application/json", **self.headers})
            retry_after = None
            try:
                with self.opener.open(req, timeout=self.timeout) as response:
                    data = json.load(response)
                if not isinstance(data, dict) or not isinstance(data.get("data"), list):
                    raise ApiError(f"Unexpected response schema on {path}")
                return data
            except HTTPError as exc:
                status = exc.code
                retry_after = exc.headers.get("Retry-After") if exc.headers else None
                exc.close()
                if status not in (408, 429, 500, 502, 503, 504, 529) or attempt == self.attempts-1:
                    raise ApiError(f"HTTP {status} on {path}") from None
            except (URLError, TimeoutError, OSError):
                if attempt == self.attempts-1:
                    raise ApiError(f"Network failure on {path}") from None
            except (ValueError, UnicodeError):
                raise ApiError(f"Invalid JSON on {path}") from None
            delay = min(60, 2 ** attempt + random.random())
            if retry_after:
                try:
                    delay = max(delay, float(retry_after))
                except ValueError:
                    try:
                        delay = max(delay, (parsedate_to_datetime(retry_after)-utc_now()).total_seconds())
                    except (ValueError, TypeError, OverflowError):
                        pass
            time.sleep(min(120, delay))
        raise ApiError("Retry budget exhausted")

    def pages(self, path, params, cursor_param="page", cursor_field="next_page"):
        seen = set()
        query = dict(params)
        for _ in range(self.max_pages):
            page = self.get(path, query)
            if type(page.get("has_more")) is not bool:
                raise ApiError(f"Missing has_more on {path}")
            yield page
            if not page["has_more"]:
                return
            cursor = page.get(cursor_field)
            if not isinstance(cursor, str) or not cursor or cursor in seen:
                raise ApiError(f"Missing or repeated pagination cursor on {path}")
            seen.add(cursor)
            query[cursor_param] = cursor
        raise ApiError(f"Page limit exceeded on {path}; reduce chunk_days or increase max_pages")

@dataclass(frozen=True)
class Account:
    provider: str
    account_id: str         # stable label for the real provider organization
    secret_key: str         # Databricks secret NAME, not the actual API key
    mode: str = "console"   # Claude console or enterprise
    member_secret_key: str = ""  # separate Claude Enterprise member-read credential (optional)

    def __post_init__(self):
        if not re.fullmatch(r"[A-Za-z0-9_.-]+", self.account_id):
            raise ValueError("account_id must contain only letters, digits, _, ., -")
        if self.mode not in ("console", "enterprise"):
            raise ValueError("Invalid account mode")

def fact_row(day, source, product, model, project_id, api_key_id, actor_type,
             actor_id, user_id, input_tokens, output_tokens, cache_read_tokens,
             cache_write_tokens, requests, reported_total=None):
    return dict(usage_date=day, source=source, product=product, model=model,
                project_id=project_id, api_key_id=api_key_id, actor_type=actor_type,
                actor_id=actor_id, provider_user_id=user_id, input_tokens=input_tokens,
                output_tokens=output_tokens, cache_read_tokens=cache_read_tokens,
                cache_write_tokens=cache_write_tokens, requests=requests,
                reported_total_tokens=reported_total)

class UsageConnector(ABC):
    """Implement sources(), usage_pages(), parse_usage(), member_pages() for a new provider."""
    @abstractmethod
    def sources(self): ...
    @abstractmethod
    def usage_pages(self, source, start, end): ...
    @abstractmethod
    def parse_usage(self, source, page): ...
    @abstractmethod
    def member_pages(self): ...

    def parse_members(self, page):
        for item in page["data"]:
            user_id = item.get("id")
            if not isinstance(user_id, str) or not user_id:
                raise ValueError("Missing member id")
            yield dict(provider_user_id=user_id, email=item.get("email"),
                       name=item.get("name"), is_service_account=item.get("is_service_account"))

class OpenAIConnector(UsageConnector):
    def __init__(self, key, max_pages=100, sources=("completions", "embeddings", "moderations")):
        self.http = JsonHttp("https://api.openai.com", {"Authorization": "Bearer "+key}, max_pages=max_pages)
        self.enabled_sources = tuple(sources)
        if not self.enabled_sources or not set(self.enabled_sources) <= {"completions", "embeddings", "moderations"}:
            raise ValueError("Unsupported OpenAI source")

    def sources(self):
        return self.enabled_sources

    def usage_pages(self, source, start, end):
        return self.http.pages("/v1/organization/usage/"+source, {
            "start_time": unix_day(start), "end_time": unix_day(end),
            "bucket_width": "1d", "limit": 31,
            "group_by": ["user_id", "api_key_id", "project_id", "model"],
        })

    def member_pages(self):
        return self.http.pages("/v1/organization/users", {"limit": 100}, "after", "last_id")

    def parse_usage(self, source, page):
        for bucket in page["data"]:
            day = bucket_day(bucket["start_time"], bucket["end_time"], unix=True)
            for item in bucket["results"]:
                inp = count_value(item, "input_tokens")
                out = count_value(item, "output_tokens") if source == "completions" else 0
                uid, kid = item.get("user_id"), item.get("api_key_id")
                yield fact_row(day, source, "api", item.get("model"), item.get("project_id"), kid,
                    "user_candidate" if uid else ("api_key" if kid else "unknown"),
                    uid or kid, uid, inp, out,
                    count_value(item, "input_cached_tokens", optional=True),
                    count_value(item, "input_cache_write_tokens", optional=True),
                    count_value(item, "num_model_requests"))

class AnthropicConnector(UsageConnector):
    VERSION = "2026-10-21"
    BETA = "analytics-usage-cost-2026-08-24"

    def __init__(self, key, mode="console", member_key=None, max_pages=100):
        base = "https://api.anthropic.com"
        self.http = JsonHttp(base, {"x-api-key": key, "anthropic-version": self.VERSION,
                                  "anthropic-beta": self.BETA}, max_pages=max_pages)
        # Analytics-scoped Enterprise key may not be authorized to list members.
        directory_key = member_key or (key if mode == "console" else None)
        self.members = JsonHttp(base, {"x-api-key": directory_key, "anthropic-version": self.VERSION},
                                max_pages=max_pages) if directory_key else None

    def sources(self):
        return ("analytics_usage",)

    def usage_pages(self, source, start, end):
        return self.http.pages("/v1/organizations/analytics/usage", {
            "starting_at": iso_day(start), "ending_at": iso_day(end),
            "time_bucket_width": "1d", "limit": 1000, "order_by": "time", "order": "asc",
            "group_by[]": ["actor", "api_key_id", "workspace_id", "model", "product"],
        })

    def member_pages(self):
        if self.members is None:
            return None
        return self.members.pages("/v1/organizations/users", {"limit": 100}, "after_id", "last_id")

    def parse_usage(self, source, page):
        for item in page["data"]:
            day = bucket_day(item["starting_at"], item["ending_at"])
            group, usage = item["group"], item["usage"]
            actor = group.get("actor") or {}
            typ = actor.get("type")
            uid = actor.get("user_id") if typ == "user_actor" else None
            key = group.get("api_key_id")
            if typ == "user_actor" and not uid:
                raise ValueError("Claude user actor has no user_id")
            if typ == "user_actor":
                actor_type, actor_id = "user", uid
            elif typ == "service_account_actor":
                actor_type, actor_id = "service_account", actor.get("service_account_id")
            elif typ is None:
                actor_type, actor_id = "unknown", key
            elif typ in ("api_key_actor", "api_key"):
                actor_type, actor_id = "api_key", actor.get("api_key_id") or key
                key = key or actor_id
            else:
                # Keep unfamiliar actors separate. Do not assign them to a human.
                actor_type, actor_id = "other_actor", json.dumps(actor, sort_keys=True, separators=(",", ":"))
            cache = usage.get("cache_creation") or {}
            writes = sum(count_value(cache, k, optional=True) or 0 for k in
                         ("ephemeral_1h_input_tokens", "ephemeral_5m_input_tokens"))
            reads = count_value(usage, "cache_read_input_tokens")
            inp = count_value(usage, "uncached_input_tokens") + reads + writes
            out = count_value(usage, "output_tokens")
            reported = count_value(usage, "total_tokens")
            yield fact_row(day, source, group.get("product"), group.get("model"),
                group.get("workspace_id"), key, actor_type, actor_id, uid, inp, out,
                reads, writes, count_value(usage, "requests", optional=True), reported)

def connector_for(account, get_secret, max_pages=100):
    secret = get_secret(account.secret_key)
    if not secret:
        raise ValueError("Empty provider secret")
    if account.provider == "openai":
        return OpenAIConnector(secret, max_pages)
    if account.provider == "anthropic":
        members = get_secret(account.member_secret_key) if account.member_secret_key else None
        return AnthropicConnector(secret, account.mode, members, max_pages)
    raise ValueError(f"Unsupported provider: {account.provider}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Bronze and Silver processing
# MAGIC Create Delta tables, persist raw response pages, normalize counts with PySpark, validate unique fact grain and replace the refreshed daily slice.

# COMMAND ----------

"""Delta persistence and PySpark cleaning for Databricks Runtime."""
from datetime import date, timedelta
import json
import re
import uuid
from pyspark.sql import functions as F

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

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Gold reporting and identity resolution
# MAGIC Persistent SQL views perform attribution and monthly aggregations; an equivalent PySpark aggregation is included.

# COMMAND ----------

"""Gold reporting views. Identity rules are transparent and can be edited without re-ingestion."""
from pyspark.sql import functions as F

def create_reporting_views(spark, t):
    # Select either the actual user identity OR a vetted dedicated key, never the key creator.
    # The GROUP BY prevents an overlapping mapping from multiplying reported tokens.
    spark.sql(f"""
    CREATE OR REPLACE VIEW {t("silver_usage_attributed")} AS
    WITH matches AS (
        SELECT f.fact_id, count(*) AS match_count,
               max(m.employee_id) AS mapped_id, max(m.employee_email) AS mapped_email,
               max(m.employee_name) AS mapped_name
        FROM {t("silver_usage_daily")} f
        JOIN {t("employee_identity_map")} m
          ON f.tenant_id=m.tenant_id AND f.provider=m.provider AND f.account_id=m.account_id
          AND f.usage_date >= m.valid_from AND (m.valid_to IS NULL OR f.usage_date < m.valid_to)
          AND m.employee_id IS NOT NULL AND length(trim(m.employee_id)) > 0
          AND (
            (f.actor_type IN ('user','user_candidate') AND m.identity_type='user_id'
             AND f.provider_user_id=m.identity_id)
            OR
            (f.actor_type IN ('api_key','unknown') AND f.provider_user_id IS NULL
             AND m.identity_type='api_key_id' AND f.api_key_id=m.identity_id)
          )
        GROUP BY f.fact_id
    ), base AS (
        SELECT f.*, coalesce(m.match_count, 0) AS mapping_matches,
            m.mapped_id, m.mapped_email, m.mapped_name,
            lower(trim(u.email)) AS directory_email, u.name AS directory_name,
            coalesce(u.is_service_account, false) AS directory_service_account
        FROM {t("silver_usage_daily")} f
        LEFT JOIN matches m ON f.fact_id=m.fact_id
        LEFT JOIN {t("silver_provider_users")} u
          ON f.tenant_id=u.tenant_id AND f.provider=u.provider AND f.account_id=u.account_id
          AND f.provider_user_id=u.provider_user_id
    ), classified AS (
        SELECT *,
          CASE
            WHEN actor_type='service_account' OR directory_service_account THEN 'SERVICE_ACCOUNT'
            WHEN actor_type='other_actor' THEN 'OTHER_ACTOR'
            WHEN mapping_matches > 1 THEN 'AMBIGUOUS_MAPPING'
            WHEN mapping_matches = 1 THEN 'HR_MAPPED'
            WHEN actor_type IN ('user','user_candidate') AND directory_email LIKE '%@%' THEN 'PROVIDER_USER_EMAIL'
            WHEN actor_type IN ('user','user_candidate') THEN 'USER_WITHOUT_MAPPING'
            WHEN api_key_id IS NOT NULL THEN 'SHARED_OR_UNMAPPED_KEY'
            ELSE 'UNATTRIBUTED'
          END AS attribution_status
        FROM base
    )
    SELECT *,
      CASE WHEN attribution_status='HR_MAPPED' THEN concat('employee:', mapped_id)
           WHEN attribution_status='PROVIDER_USER_EMAIL' THEN concat('email:', directory_email) END AS employee_key,
      CASE WHEN attribution_status='HR_MAPPED' THEN mapped_id END AS employee_id,
      CASE WHEN attribution_status='HR_MAPPED' THEN coalesce(mapped_email, directory_email)
           WHEN attribution_status='PROVIDER_USER_EMAIL' THEN directory_email END AS employee_email,
      CASE WHEN attribution_status='HR_MAPPED' THEN coalesce(mapped_name, directory_name)
           WHEN attribution_status='PROVIDER_USER_EMAIL' THEN directory_name END AS employee_name
    FROM classified
    """)
    metrics = """sum(input_tokens) AS input_tokens, sum(output_tokens) AS output_tokens,
                 sum(total_tokens) AS total_tokens, sum(cache_read_tokens) AS cache_read_tokens,
                 sum(cache_write_tokens) AS cache_write_tokens, sum(requests) AS requests,
                 count(*) AS fact_rows, count(requests) AS requests_reported_rows, count(cache_read_tokens) AS cache_read_reported_rows,
                 count(cache_write_tokens) AS cache_write_reported_rows,
                 count(DISTINCT CASE WHEN requests > 0 OR total_tokens > 0 THEN usage_date END) AS active_days"""
    spark.sql(f"""
    CREATE OR REPLACE VIEW {t("gold_monthly_employee_provider")} AS
    SELECT tenant_id, month_start, employee_key, max(employee_id) AS employee_id,
           max(employee_email) AS employee_email, max(employee_name) AS employee_name,
           provider, account_id, attribution_status, {metrics}
    FROM {t("silver_usage_attributed")}
    WHERE employee_key IS NOT NULL
    GROUP BY tenant_id, month_start, employee_key, provider, account_id, attribution_status
    """)
    spark.sql(f"""
    CREATE OR REPLACE VIEW {t("gold_monthly_employee_total")} AS
    SELECT tenant_id, month_start, employee_key, max(employee_id) AS employee_id,
           max(employee_email) AS employee_email, max(employee_name) AS employee_name,
           count(DISTINCT provider) AS providers_used, {metrics}
    FROM {t("silver_usage_attributed")}
    WHERE employee_key IS NOT NULL
    GROUP BY tenant_id, month_start, employee_key
    """)
    spark.sql(f"""
    CREATE OR REPLACE VIEW {t("gold_monthly_employee_model")} AS
    SELECT tenant_id, month_start, employee_key, max(employee_email) AS employee_email,
           provider, account_id, product, source, model, {metrics}
    FROM {t("silver_usage_attributed")} WHERE employee_key IS NOT NULL
    GROUP BY tenant_id, month_start, employee_key, provider, account_id, product, source, model
    """)
    # Reconciles the entire organization even when employee attribution is impossible.
    spark.sql(f"""
    CREATE OR REPLACE VIEW {t("gold_monthly_attribution")} AS
    SELECT tenant_id, month_start, provider, account_id, source, attribution_status, {metrics}
    FROM {t("silver_usage_attributed")}
    GROUP BY tenant_id, month_start, provider, account_id, source, attribution_status
    """)
    spark.sql(f"""
    CREATE OR REPLACE VIEW {t("gold_monthly_coverage")} AS
    SELECT tenant_id, trunc(usage_date, 'MONTH') AS month_start, provider, account_id, source,
           count(DISTINCT usage_date) AS days_collected,
           day(last_day(usage_date)) AS calendar_days,
           min(usage_date) AS first_collected_day, max(usage_date) AS last_collected_day,
           max(collected_at) AS latest_collection_at
    FROM {t("collection_coverage")}
    GROUP BY tenant_id, trunc(usage_date, 'MONTH'), provider, account_id, source, day(last_day(usage_date))
    """)
    # Optional roster shows every licensed employee included in the supplied monthly HR roster.
    # No observed usage is NULL, not a claim of zero: collection can be incomplete or unattributed.
    spark.sql(f"""
    CREATE OR REPLACE VIEW {t("gold_monthly_roster")} AS
    WITH roster AS (
        SELECT tenant_id, month_start, employee_id, max(employee_name) AS employee_name,
               max(employee_email) AS employee_email
        FROM {t("employee_month_roster")}
        GROUP BY tenant_id, month_start, employee_id
    )
    SELECT r.*, g.total_tokens AS observed_tokens, g.input_tokens, g.output_tokens, g.requests,
       CASE WHEN g.employee_key IS NULL THEN 'NO_MAPPED_USAGE_OBSERVED'
            ELSE 'MAPPED_USAGE_OBSERVED' END AS observation_status
    FROM roster r LEFT JOIN {t("gold_monthly_employee_total")} g
       ON r.tenant_id=g.tenant_id AND r.month_start=g.month_start
       AND g.employee_key=concat('employee:', r.employee_id)
    """)

def monthly_pyspark_report(spark, tables, tenant, start_month=None):
    """Example native PySpark equivalent of the consolidated monthly report."""
    df = spark.table(tables("silver_usage_attributed")).filter(
        (F.col("tenant_id")==tenant) & F.col("employee_key").isNotNull())
    if start_month:
        df = df.filter(F.col("month_start") >= F.lit(start_month))
    return (df.groupBy("tenant_id", "month_start", "employee_key")
        .agg(F.max("employee_name").alias("employee_name"), F.max("employee_email").alias("employee_email"),
             F.sum("input_tokens").alias("input_tokens"), F.sum("output_tokens").alias("output_tokens"),
             F.sum("total_tokens").alias("total_tokens"), F.sum("requests").alias("requests"),
             F.countDistinct("provider").alias("providers_used"))
        .orderBy(F.desc("month_start"), F.desc("total_tokens")))

def assert_reconciliation(spark, tables, tenant):
    """No attribution join or mapping is allowed to create/drop tokens or fact rows."""
    def totals(name):
        return spark.table(tables(name)).filter(F.col("tenant_id")==tenant).agg(
            F.coalesce(F.sum("total_tokens"), F.lit(0)).alias("tokens"),
            F.count("*").alias("rows")).first()
    raw = totals("silver_usage_daily")
    attributed = totals("silver_usage_attributed")
    if raw != attributed:
        raise RuntimeError("Attribution reconciliation failed; check duplicate provider users")
    print(f"Reconciliation passed: {raw['rows']:,} fact rows and {raw['tokens']:,} tokens")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Synthetic demo responses
# MAGIC Simulated employees, shared keys and service accounts. The smoke test checks known totals.

# COMMAND ----------

"""Deterministic synthetic API-shaped responses. Never contacts external services."""
from datetime import timedelta

class DemoOpenAI(OpenAIConnector):
    def __init__(self):
        self.enabled_sources = ("completions", "embeddings", "moderations")

    def member_pages(self):
        yield {"data": [
            {"id":"user_alice","name":"Alice Rao","email":"alice@example.test"},
            {"id":"user_bob","name":"Bob Sen","email":"bob@example.test"},
            {"id":"svc_batch","name":"Batch Service","is_service_account":True},
            {"id":"user_no_usage","name":"Charlie Das","email":"charlie@example.test"},
        ], "has_more":False}

    def usage_pages(self, source, start, end):
        data = []
        for i in range((end-start).days):
            day = start + timedelta(days=i)
            def row(uid, kid, inp, out=0, req=1):
                item = dict(user_id=uid, api_key_id=kid, project_id="proj_demo",
                            model="demo-" + source, input_tokens=inp, num_model_requests=req)
                if source == "completions":
                    item.update(output_tokens=out, input_cached_tokens=inp//5, input_cache_write_tokens=0)
                return item
            if source == "completions":
                rows = [row("user_alice","key_alice",1000,500,5),
                        row("user_bob","key_bob",400,200,2),
                        row("svc_batch","key_service",300,100,1),
                        row(None,"key_shared",200,100,1)]
            elif source == "embeddings":
                rows = [row("user_alice","key_alice",100,req=2)]
            else:
                rows = [row("user_bob","key_bob",20)]
            data.append(dict(start_time=unix_day(day), end_time=unix_day(day+timedelta(days=1)), results=rows))
        yield {"data":data,"has_more":False}

class DemoAnthropic(AnthropicConnector):
    def __init__(self):
        pass
    def member_pages(self):
        yield {"data":[
            {"id":"claude_alice","email":"alice@example.test","name":"Alice Rao"},
            {"id":"claude_bob","email":"bob@example.test","name":"Bob Sen"},
        ],"has_more":False}
    def usage_pages(self, source, start, end):
        data = []
        for i in range((end-start).days):
            day = start + timedelta(days=i)
            def row(actor, key, uncached, cached, writes, out, req):
                return {"starting_at":iso_day(day), "ending_at":iso_day(day+timedelta(days=1)),
                    "group":{"actor":actor,"api_key_id":key,"workspace_id":"workspace_demo",
                             "product":"api","model":"demo-claude"},
                    "usage":{"uncached_input_tokens":uncached,"cache_read_input_tokens":cached,
                             "cache_creation":{"ephemeral_5m_input_tokens":writes,"ephemeral_1h_input_tokens":0},
                             "output_tokens":out,"total_tokens":uncached+cached+writes+out,"requests":req}}
            data.extend([
                row({"type":"user_actor","user_id":"claude_alice"},"ak_a",600,100,50,250,3),
                row({"type":"user_actor","user_id":"claude_bob"},"ak_b",200,50,0,150,2),
                row({"type":"service_account_actor","service_account_id":"svc_demo"},"ak_service",100,0,0,50,1),
                row({"type":"api_key_actor","api_key_id":"ak_unmapped"},"ak_unmapped",100,0,0,50,1),
            ])
        yield {"data":data,"has_more":False}

def demo_connector(account):
    return {"openai":DemoOpenAI,"anthropic":DemoAnthropic}[account.provider]()

def seed_demo_mapping(spark, tables, tenant, accounts, start, end):
    """Populate synthetic HR mapping and monthly roster; restricted to the demo tenant."""
    if tenant != "demo_company":
        raise ValueError("Demo seed requires tenant demo_company")
    users = {"openai": ("user_alice","user_bob"), "anthropic": ("claude_alice","claude_bob")}
    for account in accounts:
        for uid, eid, name, email in zip(users[account.provider], ("EMP001","EMP002"),
                                         ("Alice Rao","Bob Sen"), ("alice@example.test","bob@example.test")):
            # IDs come from fixed synthetic fixtures; account ID is validated on construction.
            spark.sql(f"""MERGE INTO {tables("employee_identity_map")} t
                USING (SELECT 'demo_company' AS tenant_id, '{account.provider}' AS provider,
                  '{account.account_id}' AS account_id, 'user_id' AS identity_type, '{uid}' AS identity_id,
                  '{eid}' AS employee_id, '{email}' AS employee_email, '{name}' AS employee_name,
                  DATE '2000-01-01' AS valid_from, CAST(NULL AS DATE) AS valid_to) s
                ON t.tenant_id=s.tenant_id AND t.provider=s.provider AND t.account_id=s.account_id
                AND t.identity_type=s.identity_type AND t.identity_id=s.identity_id AND t.valid_from=s.valid_from
                WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")
    month = start.replace(day=1)
    while month < end:
        for eid, name, email in (
            ("EMP001","Alice Rao","alice@example.test"),
            ("EMP002","Bob Sen","bob@example.test"),
            ("EMP003","Charlie Das","charlie@example.test")):
            spark.sql(f"""MERGE INTO {tables("employee_month_roster")} t
                USING (SELECT 'demo_company' AS tenant_id, DATE '{month}' AS month_start,
                '{eid}' AS employee_id, '{name}' AS employee_name, '{email}' AS employee_email) s
                ON t.tenant_id=s.tenant_id AND t.month_start=s.month_start AND t.employee_id=s.employee_id
                WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")
        month = (month + timedelta(days=32)).replace(day=1)

def assert_demo_totals(spark, tables, tenant, accounts, start, end):
    """Validate the seeded interval only, even when prior demo periods are present."""
    from pyspark.sql import functions as F
    active = {(a.provider,a.account_id) for a in accounts}
    filter_accounts = None
    for provider, account in active:
        condition = (F.col("provider")==provider) & (F.col("account_id")==account)
        filter_accounts = condition if filter_accounts is None else filter_accounts | condition
    df = spark.table(tables("silver_usage_attributed")).filter(
        (F.col("tenant_id")==tenant) & (F.col("usage_date")>=F.lit(start)) &
        (F.col("usage_date")<F.lit(end)) & filter_accounts)
    by_user = {r["employee_id"]:r["tokens"] for r in df.groupBy("employee_id").agg(
        F.sum("total_tokens").alias("tokens")).collect()}
    days = (end-start).days
    per_day = {"openai": (1600,620,700), "anthropic": (1000,400,300)}
    expected = {k: sum(per_day[a.provider][i] for a in accounts)*days
                for i,k in enumerate(("EMP001","EMP002",None))}
    if by_user != expected:
        raise RuntimeError(f"Demo smoke test failed. Expected {expected}, got {by_user}")
    print("Demo smoke test passed: employee attribution, unknown/service token totals and cache arithmetic.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Configuration
# MAGIC Use the notebook widgets for dates, provider credentials and destination. Store actual keys only in Databricks secrets.

# COMMAND ----------

# Configuration cell: non-secret job parameters. This file is embedded by build_notebook.py.
def ensure_widget(name, default, choices=None):
    try:
        dbutils.widgets.get(name)
    except Exception:
        if choices:
            dbutils.widgets.dropdown(name, default, choices)
        else:
            dbutils.widgets.text(name, default)

ensure_widget("mode", "demo", ["demo", "live"])
ensure_widget("providers", "both", ["both", "openai", "anthropic"])
ensure_widget("catalog", spark.sql("SELECT current_catalog()").first()[0])
ensure_widget("schema", "")          # blank: ai_usage_demo or ai_usage
ensure_widget("tenant_id", "")       # required in live mode; stable organization/company label
ensure_widget("start_date", "")      # blank: UTC today minus 7 days
ensure_widget("end_date", "")        # blank: UTC today; exclusive
ensure_widget("chunk_days", "7")
ensure_widget("max_pages", "100")
ensure_widget("secret_scope", "ai-usage")
ensure_widget("openai_account_id", "openai_org")
ensure_widget("openai_secret_name", "openai-admin")
ensure_widget("anthropic_account_id", "anthropic_org")
ensure_widget("anthropic_secret_name", "anthropic-admin")
ensure_widget("anthropic_mode", "console", ["console", "enterprise"])
ensure_widget("anthropic_member_secret_name", "")  # optional separate Enterprise members key

def param(name):
    return dbutils.widgets.get(name).strip()

mode = param("mode")
providers = ["openai","anthropic"] if param("providers") == "both" else [param("providers")]
tenant = "demo_company" if mode == "demo" else param("tenant_id")
if not tenant or (mode == "live" and tenant == "demo_company"):
    raise ValueError("Set a unique tenant_id for live data; demo_company is reserved")
schema = param("schema") or ("ai_usage_demo" if mode=="demo" else "ai_usage")
if mode == "live" and schema == "ai_usage_demo":
    raise ValueError("Choose a separate live schema")
today_utc = utc_now().date()
start = date.fromisoformat(param("start_date")) if param("start_date") else today_utc-timedelta(days=7)
end = date.fromisoformat(param("end_date")) if param("end_date") else today_utc
tables = Tables(param("catalog"), schema)

accounts = []
if "openai" in providers:
    accounts.append(Account("openai",param("openai_account_id"),param("openai_secret_name")))
if "anthropic" in providers:
    accounts.append(Account("anthropic",param("anthropic_account_id"),param("anthropic_secret_name"),
                    param("anthropic_mode"),param("anthropic_member_secret_name")))

if mode == "live" and "anthropic" in providers:
    earliest = max(date(2026,1,1), today_utc-timedelta(days=365))
    if start < earliest:
        raise ValueError(f"Claude analytics start_date must be >= {earliest}; use a separate historical connector for older data.")
print(f"Mode: {mode} | Target: {tables.namespace} | Tenant: {tenant} | UTC dates: [{start}, {end})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Run the pipeline
# MAGIC This creates the tables and views, refreshes the selected time range and verifies reconciliation.

# COMMAND ----------

# Provision the tables and reporting views.
# Credentials are read only in live mode and never written to Delta or printed.
tables.setup(spark)
create_reporting_views(spark, tables)
if mode == "demo":
    seed_demo_mapping(spark,tables,tenant,accounts,start,end)
    run_id = run_pipeline(spark,tables,tenant,accounts,start,end,
                         chunk_days=int(param("chunk_days")),max_pages=int(param("max_pages")),
                         connector_factory=demo_connector)
else:
    def get_secret(name):
        return dbutils.secrets.get(scope=param("secret_scope"),key=name)
    run_id = run_pipeline(spark,tables,tenant,accounts,start,end,get_secret=get_secret,
                         chunk_days=int(param("chunk_days")),max_pages=int(param("max_pages")))

assert_reconciliation(spark,tables,tenant)
if mode == "demo":
    assert_demo_totals(spark,tables,tenant,accounts,start,end)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. View monthly usage
# MAGIC The consolidated view groups the same person across providers by approved employee ID (preferred), or normalized provider-user email (provisional). Rows reflect observed data; inspect coverage before reporting zero usage or treating a month as complete.

# COMMAND ----------

display(monthly_pyspark_report(spark,tables,tenant,start.replace(day=1)))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Breakdown by employee and provider

# COMMAND ----------

display(spark.table(tables("gold_monthly_employee_provider"))
        .filter((F.col("tenant_id")==tenant) & (F.col("month_start")>=F.lit(start.replace(day=1))))
        .orderBy(F.desc("month_start"), F.desc("total_tokens")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Attribution and coverage checks
# MAGIC Total tokens for all usage include service accounts, unsafely shared/missing identities and unattributed usage. Collection coverage records successful API reads, not proof that the provider has finalized the data.

# COMMAND ----------

display(spark.table(tables("gold_monthly_attribution"))
        .filter((F.col("tenant_id")==tenant) & (F.col("month_start")>=F.lit(start.replace(day=1))))
        .orderBy(F.desc("month_start"),"provider","attribution_status"))
display(spark.table(tables("gold_monthly_coverage"))
        .filter((F.col("tenant_id")==tenant) & (F.col("month_start")>=F.lit(start.replace(day=1))))
        .orderBy(F.desc("month_start"),"provider","source"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10. Optional HR roster report
# MAGIC Demo includes Charlie, an employee with no mapped usage. In live mode, populate employee_month_roster and employee_identity_map from verified HR/identity data. Missing observed usage stays NULL, not automatically zero.

# COMMAND ----------

display(spark.table(tables("gold_monthly_roster"))
        .filter((F.col("tenant_id")==tenant) & (F.col("month_start")>=F.lit(start.replace(day=1))))
        .orderBy(F.desc("month_start"), F.desc_nulls_last("observed_tokens")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 11. Audit the current run

# COMMAND ----------

display(spark.table(tables("collection_audit"))
        .filter(F.col("run_id")==run_id).orderBy("provider","source","window_start"))
