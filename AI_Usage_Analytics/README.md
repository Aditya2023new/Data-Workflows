# AI Usage Analytics

A modular Python/PySpark project that ingests organization-level AI API usage,
normalizes token metrics, resolves provider identities to employees, and produces monthly
reports in Databricks. No API secrets belong in this repository.

## 1. Quick start (Databricks)

**Use the self-contained notebook first.** This ZIP is the editable project, not a Databricks
.DBC archive. Extract it and import **notebooks/AI_Usage_Analytics_Databricks.py** into a
Databricks Workspace folder (Workspace → folder → Import → File). The source includes
Databricks cell markers and explanatory Markdown, so it imports as a notebook.
Attach Databricks compute with PySpark and Delta Lake (a current LTS runtime using a
Unity Catalog-enabled workspace is recommended).

1. Select an existing writable catalog in the notebook widget. The default is the
   current catalog. If a new schema cannot be created, ask an administrator to grant
   the appropriate Unity Catalog access or choose a writable existing schema.
2. Keep **mode = demo** and **providers = both**. Leave dates blank for the last
   seven completed UTC days. Leave schema blank for `ai_usage_demo`.
3. Select **Run all**. The notebook creates tables and views, executes the whole
   ingestion and reporting flow, checks the fixture totals, and shows result tables.
4. Run the same configuration a second time. Silver/Gold totals must remain the
   same. Bronze and audit tables intentionally retain new run history.
5. Switch to live mode only after setting up credentials and checking the product
   coverage below.

The notebook is self-contained: no pip install is needed. The modular project is for
editing, version control and future extension. It uses Python's standard library
for HTTP and Databricks' included PySpark, Spark SQL and Delta Lake.

### Demo expected results

For exactly one UTC day with both demo providers selected:

| Employee | OpenAI tokens | Claude tokens | Total |
|---|---:|---:|---:|
| Alice Rao (EMP001) | 1,600 | 1,000 | 2,600 |
| Bob Sen (EMP002) | 620 | 400 | 1,020 |
| Charlie Das (EMP003) | — | — | No mapped usage observed |
| Nonemployee / unknown | 700 | 300 | 1,000 |
| **Organization total** | **2,920** | **1,700** | **4,620** |

Multiply by the number of days for a single interval. If a date range straddles
two UTC months, the Gold report splits the total by month. Older demo data in the
same schema remains visible; the smoke test always checks the current interval.

All names, IDs and token counts in demo mode are synthetic.

## 2. Product coverage and API access

| Product | Endpoint(s) | Identity/granularity |
|---|---|---|
| OpenAI API organization | GET /v1/organization/usage/completions, /embeddings, /moderations | UTC daily grouped by user_id, api_key_id, project_id, model |
| OpenAI organization directory | GET /v1/organization/users | ID → user name/email; service-account flag when supplied |
| Claude Console | GET /v1/organizations/analytics/usage | UTC daily grouped by actor, api_key_id, workspace_id, model, product |
| Claude Enterprise | Same analytics endpoint; Enterprise key needs read:analytics | Actual actor; API key/workspace dimensions may be null |
| Claude directory | GET /v1/organizations/users | ID → user name/email; Enterprise needs separate member-authorized credential if analytics key cannot read members |

- OpenAI API organization admin keys are not regular project keys. An API
  organization is not the same as a ChatGPT Business/Enterprise seat workspace.
  The OpenAI connector **does not** report ChatGPT web/app seat token usage.
  ChatGPT workspace reports expose different adoption/activity metrics; exact
  per-seat token metrics must be validated independently before adding a connector.
- Claude's new Usage and Cost Analytics API is documented as beta; the connector
  uses header `anthropic-beta: analytics-usage-cost-2026-08-24` and
  `anthropic-version: 2026-10-21`. It supports Console and eligible Claude Enterprise
  organizations. For Enterprise, create a key with `read:analytics` in the enterprise
  admin settings. A Console admin key and an Enterprise analytics key aren't
  interchangeable. Choose the matching mode.
- Do not silently switch to legacy Claude usage reporting or add it together with
  analytics results. The new endpoint has a different scope and a 31-day request
  limit; the current documented historical limit is January 1, 2026 or the last
  365 days, whichever is later. Older history requires a separately designed source.
- OpenAI completions include reported input/output token categories; embeddings and
  moderations are input-only. This project does not capture non-token metrics such
  as image counts, audio seconds, tool fees, or storage. It is **not** a full bill or
  license-cost reconciliation. Claude product breakdown is retained. Aggregate
  tokens across providers are useful for volume monitoring, but tokenizers differ.
- Service account activity, shared keys, unsupported identities and null dimensions
  remain visible in organization totals. An exact employee breakdown for a shared
  key cannot be recovered from aggregated provider usage. For shared application
  traffic, instrument a trusted API gateway to record authenticated employee ID,
  request ID and provider-reported usage (not prompts), then design a separately
  reconciled connector. Never assign all shared-key usage to the person who created it.

### Live configuration

Using an authenticated Databricks CLI (modern CLI), create a workspace secret scope:
```bash
databricks secrets create-scope ai-usage
databricks secrets put-secret ai-usage openai-admin
databricks secrets put-secret ai-usage anthropic-admin
# Optional: separate organization-member credential for Claude Enterprise
databricks secrets put-secret ai-usage anthropic-members
```
The put-secret commands prompt for the values. If the scope exists already, reuse it.
Restrict secret READ to the job service principal and authorized admins.
Use the appropriate organization-level provider credentials, not project/personal
model-call keys. Never paste a key into a notebook widget or source file.

| Widget | Live value/example |
|---|---|
| mode | live |
| providers | both (or openai/anthropic to test one) |
| catalog | your existing catalog |
| schema | ai_usage (blank chooses it) |
| tenant_id | acme_corp |
| start_date | 2026-11-01 |
| end_date | 2026-12-01 (exclusive) |
| chunk_days | 7 (1–31 supported) |
| max_pages | 100 per window; safety cap |
| secret_scope | ai-usage |
| openai_account_id | acme_openai_prod |
| openai_secret_name | openai-admin |
| anthropic_account_id | acme_claude_prod |
| anthropic_secret_name | anthropic-admin |
| anthropic_mode | console or enterprise |
| anthropic_member_secret_name | anthropic-members for a separate authorized key; blank is optional for Enterprise |

The tenant and account IDs are **your stable labels** for the actual organization
each secret accesses. Do not reuse a label with a different underlying organization
and do not collect the same organization under two labels. Use a new label if the
organization changes. For multiple organizations use multiple Account entries
in the configuration cell; ensure provider/account pairs are unique.

Run an initial month or backfill (split into chunks automatically), verify coverage
and reconcile against the admin dashboard at the same UTC range and source scope.
For Enterprise analytics without a member credential, populate the identity map
directly with the true provider user IDs. Other permission errors fail visibly.

## 3. Architecture and data model

```text
OpenAI Admin API      Claude Analytics API
       |                      |
       +----- HTTP connectors-+
                  |
       pagination + retry + complete window
                  |
       bronze_usage_pages (Delta JSON)
                  |
       provider parser -> PySpark typed DataFrame
                  |
       DQ checks, stable grain, replaceWhere
                  |
       silver_usage_daily (Delta)
             |           |
    provider directory   approved HR identity map
             |           |
             +-----------+
                  |
       silver_usage_attributed (view)
                  |
       Gold monthly reporting views
                  |
       Databricks SQL / dashboard / downstream systems

 Independently: collection_audit + collection_coverage
```

Every managed table/view is created in the selected catalog.schema. No cloud path
or external database is required.

| Object | Type | Purpose |
|---|---|---|
| bronze_usage_pages | Delta table | Raw page JSON + provider, account, source, window, run, ingestion time |
| silver_provider_users | Delta table | Latest known identity; users no longer listed are retained |
| silver_usage_daily | Delta table | One row per day/provider/account/source/actor/key/project/model/product; normalized metrics |
| employee_identity_map | Delta table | Approved effective-dated mapping from provider user/dedicated key to HR ID |
| employee_month_roster | Delta table | Optional HR list of licensed people for each month |
| silver_usage_attributed | View | Joins facts and directory/map; maps only eligible identities |
| collection_audit | Delta table | Run/window status, pages, facts and sanitized error |
| collection_coverage | Delta table | Days successfully retrieved per source/account, including no-result days |
| gold_monthly_employee_total | View | Employee monthly totals across providers |
| gold_monthly_employee_provider | View | Employee/provider/account/status monthly breakdown |
| gold_monthly_employee_model | View | Employee usage by provider, source, product and model |
| gold_monthly_attribution | View | All tokens, grouped by attribution status, source and account |
| gold_monthly_coverage | View | Collected days vs days in calendar month |
| gold_monthly_roster | View | Left join mapped monthly usage onto the optional HR roster |

The stable `fact_id` hashes the natural grain using a null-preserving structured
JSON representation. Corrections and removed rows are handled by replacing the
complete account/source/date slice only after all pages are fetched and validated.
Empty complete responses delete prior facts for that slice.
Bronze and audit append every run for troubleshooting; do not sum Bronze JSON
directly across reruns. Writes across multiple tables are separate Delta transactions;
if a job fails partway through, rerun the same period and review the audit and
coverage. A member-directory or credential error may occur before a window audit
exists; the notebook/job fails with a sanitized status.

## 4. Identity resolution and HR mapping

The most reliable company-wide ID is an immutable HR employee ID, not an email.
Provide a reviewed mapping for **each provider/account** that corresponds to a
corporate employee. `valid_to` is exclusive; NULL means open-ended. Avoid overlapping
mappings and reused/shared keys. Unknown or ambiguous rows are not attributed.

The following SQL uses an illustrative target and fake IDs. Replace them with
verified provider IDs / trusted HR data. For repeatable production updates, use
a controlled MERGE from HR rather than repeating INSERTs.

```sql
INSERT INTO main.ai_usage.employee_identity_map VALUES
('acme_corp','openai','acme_openai_prod','user_id','user_abc',
 'E001','employee@example.com','Example Employee',DATE '2026-01-01',NULL),
('acme_corp','anthropic','acme_claude_prod','user_id','user_xyz',
 'E001','employee@example.com','Example Employee',DATE '2026-01-01',NULL);
```

Only if a key is verifiably dedicated to one employee for the entire validity
period, use `identity_type='api_key_id'` with the provider key ID (not the secret).
The mapping is applied only when usage has no actual user identity and the actor
is a key or unknown. Known service accounts and other nonhuman actors override it.

If there is no HR mapping but the provider gives a user ID whose directory email
is available, the view uses normalized email as a **provisional** employee grouping
key (status PROVIDER_USER_EMAIL). This can combine matching addresses across
providers within a tenant. It is not proof of employee status. Directory data is
the most recently observed information, not an historical point-in-time roster.
Use effective-dated HR mappings for renamed, shared/recycled, external or alias
emails and for reliable historical reporting. All identities not mapped to an
employee are still available in the attribution view.

For all 100 licensed employees, load one row per employee per month into the
roster table:

```sql
INSERT INTO main.ai_usage.employee_month_roster VALUES
('acme_corp', DATE '2026-11-01', 'E001', 'Example Employee', 'employee@example.com');
```

Use `gold_monthly_roster` for employees with no observed mapped usage. It leaves
those token counts NULL rather than claiming zero from missing/late or
unattributable data. Check every expected account/source's coverage before
treating a month as complete. The roster joins on explicit HR ID, not email
fallback, so populate the identity map for all license holders.

## 5. Token arithmetic and data quality

- **OpenAI:** total = input_tokens + output_tokens. The documented input metric
  already includes cached input and cache writes when reported, so don't add
  those breakdowns again. Embeddings/moderations have output=0. Missing optional
  cache metrics are NULL, not invented zeros.
- **Claude:** input = uncached_input_tokens + cache_read_input_tokens +
  cache_creation.ephemeral_5m_input_tokens + cache_creation.ephemeral_1h_input_tokens.
  Total = input + output; compared to the provider-reported total_tokens. A mismatch
  fails the window. Requests may be null and may represent execution spans for
  non-model activity, not necessarily HTTP calls. Cross-provider "requests" are
  workload counts, not a uniform billing metric.
- Date windows use UTC and exclusive end boundaries; dates outside the interval,
  duplicate fact grains, missing required counts, negative counts or inconsistent
  cache arithmetic fail validation rather than polluting the report.
- Mapping overlaps are labeled AMBIGUOUS_MAPPING, not duplicated. A reconciliation
  check compares the total fact rows and tokens before/after attribution.
- The Gold cache fields sum reported values only; the cache_reported_rows counts
  expose incomplete coverage of optional breakdowns.
- Monthly Gold views are live: changes to Silver or the identity map take effect
  without re-ingestion. Employee names/emails displayed in aggregate are a
  representative value (MAX); employee_key is the reporting grain.

## 6. Query the output

```sql
SELECT month_start, employee_id, employee_name, employee_email,
       input_tokens, output_tokens, total_tokens, requests, providers_used
FROM main.ai_usage.gold_monthly_employee_total
WHERE tenant_id='acme_corp' AND month_start=DATE '2026-11-01'
ORDER BY total_tokens DESC;

SELECT provider, source, attribution_status, SUM(total_tokens) AS tokens
FROM main.ai_usage.gold_monthly_attribution
WHERE tenant_id='acme_corp' AND month_start=DATE '2026-11-01'
GROUP BY provider, source, attribution_status
ORDER BY tokens DESC;

SELECT * FROM main.ai_usage.gold_monthly_coverage
WHERE tenant_id='acme_corp' AND month_start=DATE '2026-11-01';
```

Also use the notebook's `monthly_pyspark_report()` example for PySpark-only
transformation and display. For BI, connect Databricks SQL or another authorized
downstream tool to the Gold views. Publish only the minimum access-controlled
reporting data needed by the audience.

## 7. Operation and scale

- After the initial backfill, configure a Databricks Lakeflow Job to run daily
  with the date widgets blank, so the previous seven UTC days are refreshed.
  Set max concurrent runs to **1 per destination schema**, and configure
  job failure notifications and retries. Do not run overlapping jobs against
  the same destination. Monthly reporting can use those refreshed daily facts.
- The recent lookback allows for delayed/updated vendor metrics. Claude documents
  data may take up to 24 hours to refresh; successful reads are not a finalization
  guarantee. Re-run closed months if vendor corrections occur. The optional
  expected account/source checklist should be compared against coverage; a source
  with no successful run does not appear in coverage.
- HTTP calls happen on the driver to prevent executor secrets/duplicate requests.
  Only one bounded provider/source/time window is loaded in driver memory; then
  PySpark validates and writes it. Reduce chunk_days (e.g. 1) for high-volume
  organizations, and adjust max_pages within sensible bounds. At much larger
  scale, stream pages to a staging Delta table/volume and use distributed
  JSON parsing rather than accumulating a window in memory.
- Tables start unpartitioned for a 100-person organization. For high-volume
  environments, benchmark clustering/data skipping by tenant, provider and
  usage_date; compact appropriately and consider materializing Gold views as
  scheduled incremental tables.
- Bronze retains raw usage metadata, including identity/key IDs, not prompts
  or API secret values. Apply separate access controls and retention to Bronze,
  identity mapping, audit, and Gold. Restrict access to individual-level usage to
  authorized corporate administrators and report owners; inform employees as
  appropriate under the organization's policies. Grant only needed privileges.
  Define deletion/retention procedures for departed users and historical usage.
- Operational alerts: incomplete run, token reconciliation mismatch, unusually
  large unattributed share, missing expected account/source/day, and stale
  coverage. Investigate 401/403 (credential scope), 429 (limit/retry exhausted),
  400 (parameter/version/date), and 5xx (provider fault). Never log API secrets.
- Do not combine the Claude legacy API and new analytics API for the same
  source and period; this could double count.

## 8. Extend the project

```text
AI_Usage_Analytics/
  README.md
  ai_usage/
    api.py                # connector contract, HTTP, OpenAI/Claude parsing
    pipeline.py           # tables, PySpark normalization, Delta write, audit
    reporting.py          # identity attribution and monthly views
    demo.py               # deterministic fixtures and Databricks smoke checks
  notebook_config.py      # configuration cell
  notebook_run.py         # run cell
  build_notebook.py       # combine source files into single notebook
  notebooks/
    AI_Usage_Analytics_Databricks.py
  tests/
    test_connectors.py    # standard-library unittest
```

To add a provider:
1. Implement UsageConnector with source list, page retrieval, response normalization
   and user directory lookup. Register the connector factory and extend widgets.
2. Preserve the common fact grain. If adding a new grouping dimension, update
   the typed schema and fact_id grain before collecting it.
3. Document token definitions and avoid duplicate source scopes; add fixtures,
   missing-field, paging and nonhuman-attribution tests.
4. Extend identity mapping only with verified employee IDs.
5. Regenerate the notebook from the project root: `python build_notebook.py`.
6. Use the modular package for version control, CI and production packaging.

## 9. Verification / limitations

- Local standard-library unit tests: `python -m unittest discover -s tests -v`.
- Notebook and modules were syntax-compiled. The synthetic connector fixtures
  validate the expected one-day token totals and paging/identity parsing.
- Databricks/PySpark/Delta execution and calls to live provider APIs have not been
  performed here: this environment lacks Spark and no real credentials were
  supplied. Run the notebook in demo mode for the end-to-end Delta/Spark smoke
  test; then use a small, authorized live window. Confirm actual API response
  schemas/permissions and portfolio coverage before production rollout.
- The Claude beta API can change. Review the linked official reference when
  upgrading its version or when counts/response shapes change.

### Official references (reviewed December 2026)

- OpenAI completions usage: https://developers.openai.com/api/reference/resources/admin/subresources/organization/subresources/usage/methods/completions/
- OpenAI embeddings: https://developers.openai.com/api/reference/resources/admin/subresources/organization/subresources/usage/methods/embeddings
- OpenAI moderations: https://developers.openai.com/api/reference/resources/admin/subresources/organization/subresources/usage/methods/moderations
- OpenAI list users: https://developers.openai.com/api/reference/resources/admin/subresources/organization/subresources/users/methods/list
- ChatGPT workspace analytics: https://help.openai.com/en/articles/10875114-workspace-analytics-for-chatgpt-enterprise-and-edu
- Claude Usage and Cost Analytics: https://platform.claude.com/docs/en/manage-claude/usage-cost-analytics-api
- Claude usage schema: https://platform.claude.com/docs/en/api/beta/organization/analytics/usage
- Claude Admin API: https://platform.claude.com/docs/en/manage-claude/admin-api
- Claude organization users: https://platform.claude.com/docs/en/api/organization/users/list
- Databricks notebook import: https://docs.databricks.com/aws/en/notebooks/notebook-export-import
- Databricks workspace secret scopes: https://docs.databricks.com/aws/en/security/secrets/workspace-secret-scopes
- Delta selective overwrite: https://docs.databricks.com/aws/en/delta/selective-overwrite
