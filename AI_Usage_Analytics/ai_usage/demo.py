"""Deterministic synthetic API-shaped responses. Never contacts external services."""
from datetime import timedelta
from .api import OpenAIConnector, AnthropicConnector, iso_day, unix_day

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
