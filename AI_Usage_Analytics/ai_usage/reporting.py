"""Gold reporting views. Identity rules are transparent and can be edited without re-ingestion."""
from pyspark.sql import functions as F
from .pipeline import Tables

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
