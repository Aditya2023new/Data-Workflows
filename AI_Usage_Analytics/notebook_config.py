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
