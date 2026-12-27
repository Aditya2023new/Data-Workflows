"""Regenerate the readable, self-contained Databricks source notebook from the modules."""
from pathlib import Path

ROOT = Path(__file__).resolve().parent
out = ROOT / "notebooks" / "AI_Usage_Analytics_Databricks.py"
parts = ["# Databricks notebook source\n"]
def md(lines):
    parts.append("# MAGIC %md\n" + "\n".join("# MAGIC "+line if line else "# MAGIC" for line in lines.splitlines())+"\n")
def cell(code):
    parts.append(code.rstrip()+"\n")
md("""# AI Usage Analytics — OpenAI and Anthropic
**Employee-level token analytics using Python, PySpark and Delta Lake.**

Run with `mode=demo` first; no API credentials are required. Select an existing writable catalog, attach Databricks compute, and **Run all**.

Data flow: Provider Admin APIs → Bronze JSON → Silver daily facts + provider users → identity attribution → Gold monthly usage views.

OpenAI covers API completions, embeddings and moderations, not ChatGPT seat messages. Claude covers the new Usage & Cost Analytics beta; Enterprise requires a read:analytics key. Only actual users or explicitly approved dedicated key mappings are attributed. Shared/system usage stays separate.

Live mode needs secret scope/key names (not API keys in widgets). All dates are UTC; start inclusive, end exclusive. Review README in the complete project for setup, limits and security.""")
sections = [
("ai_usage/api.py","## 1. API connectors\nHTTP retry, pagination, daily windows, provider-specific payload parsing and connector interface."),
("ai_usage/pipeline.py","## 2. Bronze and Silver processing\nCreate Delta tables, persist raw response pages, normalize counts with PySpark, validate unique fact grain and replace the refreshed daily slice."),
("ai_usage/reporting.py","## 3. Gold reporting and identity resolution\nPersistent SQL views perform attribution and monthly aggregations; an equivalent PySpark aggregation is included."),
("ai_usage/demo.py","## 4. Synthetic demo responses\nSimulated employees, shared keys and service accounts. The smoke test checks known totals."),
("notebook_config.py","## 5. Configuration\nUse the notebook widgets for dates, provider credentials and destination. Store actual keys only in Databricks secrets."),
("notebook_run.py","## 6. Run the pipeline\nThis creates the tables and views, refreshes the selected time range and verifies reconciliation.")
]
for path, heading in sections:
    md(heading)
    source=(ROOT/path).read_text()
    # Imports are unnecessary in the flattened notebook; definitions appear in previous cells.
    cell("\n".join(line for line in source.splitlines() if not line.startswith("from .")))
md("""## 7. View monthly usage
The consolidated view groups the same person across providers by approved employee ID (preferred), or normalized provider-user email (provisional). Rows reflect observed data; inspect coverage before reporting zero usage or treating a month as complete.""")
cell('''display(monthly_pyspark_report(spark,tables,tenant,start.replace(day=1)))''')
md("## 8. Breakdown by employee and provider")
cell('''display(spark.table(tables("gold_monthly_employee_provider"))
        .filter((F.col("tenant_id")==tenant) & (F.col("month_start")>=F.lit(start.replace(day=1))))
        .orderBy(F.desc("month_start"), F.desc("total_tokens")))''')
md("## 9. Attribution and coverage checks\nTotal tokens for all usage include service accounts, unsafely shared/missing identities and unattributed usage. Collection coverage records successful API reads, not proof that the provider has finalized the data.")
cell('''display(spark.table(tables("gold_monthly_attribution"))
        .filter((F.col("tenant_id")==tenant) & (F.col("month_start")>=F.lit(start.replace(day=1))))
        .orderBy(F.desc("month_start"),"provider","attribution_status"))
display(spark.table(tables("gold_monthly_coverage"))
        .filter((F.col("tenant_id")==tenant) & (F.col("month_start")>=F.lit(start.replace(day=1))))
        .orderBy(F.desc("month_start"),"provider","source"))''')
md("## 10. Optional HR roster report\nDemo includes Charlie, an employee with no mapped usage. In live mode, populate employee_month_roster and employee_identity_map from verified HR/identity data. Missing observed usage stays NULL, not automatically zero.")
cell('''display(spark.table(tables("gold_monthly_roster"))
        .filter((F.col("tenant_id")==tenant) & (F.col("month_start")>=F.lit(start.replace(day=1))))
        .orderBy(F.desc("month_start"), F.desc_nulls_last("observed_tokens")))''')
md("## 11. Audit the current run")
cell('''display(spark.table(tables("collection_audit"))
        .filter(F.col("run_id")==run_id).orderBy("provider","source","window_start"))''')
out.parent.mkdir(exist_ok=True)
out.write_text(parts[0]+"\n# COMMAND ----------\n\n".join(parts[1:]))
print(out)
