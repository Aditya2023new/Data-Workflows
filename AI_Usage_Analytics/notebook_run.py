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
