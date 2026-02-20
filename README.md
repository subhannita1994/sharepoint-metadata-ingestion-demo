# SharePoint Governance Demo — Databricks Pipeline

Ingest SharePoint **site and file metadata** (no file content) via the Microsoft Graph API, land it in Delta Lake using a Bronze-to-Silver medallion architecture, and serve governance analytics through a Databricks Genie Space.

## Architecture

```
Microsoft Graph API
        │
        ▼
  ┌───────────┐     ┌───────────┐     ┌─────────────┐
  │  Bronze    │ ──▶ │  Silver    │ ──▶ │ Genie Space │
  │ sp_raw_*   │     │ 5 tables  │     │ 10 queries  │
  └───────────┘     └───────────┘     └─────────────┘
```

**Bronze tables:** `sp_raw_sites`, `sp_raw_files` (MERGE/upsert, idempotent)

**Silver tables:** `site_summary`, `file_inventory`, `duplicate_candidates`, `retention_candidates`, `file_type_summary`, `pipeline_run_log`

## Prerequisites

| Requirement | Details |
|---|---|
| Databricks workspace | Unity Catalog enabled |
| Compute | Serverless (no cluster config needed) |
| Databricks CLI | v0.200+ installed and authenticated (`databricks auth login`) |
| Microsoft 365 tenant | Azure AD app registration with **Application** permissions: `Sites.Read.All` |
| Python packages on cluster | `msal`, `requests` (pre-installed on Databricks Runtime 14+) |

## 1. Set up Databricks Secrets

Create a secret scope and store your Azure AD app credentials. Run these from your local terminal with the Databricks CLI:

```bash
databricks secrets create-scope sp-demo
databricks secrets put-secret sp-demo tenant-id
databricks secrets put-secret sp-demo client-id
databricks secrets put-secret sp-demo client-secret
```

Each `put-secret` command will prompt you for the value interactively.

## 2. Deploy the Bundle

```bash
cd sharepoint-governance-demo

# Deploy to dev (default target)
databricks bundle deploy --target dev

# Deploy to production
databricks bundle deploy --target prod
```

## 3. Run the Pipeline

One-time manual run:

```bash
databricks bundle run sharepoint_governance_pipeline
```

The job is also scheduled to run **weekly on Monday at 06:00 UTC**. Edit the cron expression in `resources/workflow.yml` to change the schedule.

## 4. Set Up the Genie Space

This step is manual in the Databricks UI:

1. Navigate to **SQL > Genie Spaces** and click **Create Genie Space**.
2. Give it a name, e.g. *SharePoint Governance Assistant*.
3. Under **Tables**, add all Silver tables from `sharepoint_governance.silver`:
   - `site_summary`
   - `file_inventory`
   - `duplicate_candidates`
   - `retention_candidates`
   - `file_type_summary`
4. Under **Trusted SQL queries**, paste in each of the 10 queries from `genie_trusted_queries.sql`. Use the `-- query_name:` comment as the query title.
5. Save the Genie Space. Users can now ask natural-language questions about SharePoint governance data.

## Project Structure

```
sharepoint-governance-demo/
├── databricks.yml              # DAB bundle definition
├── resources/
│   └── workflow.yml            # Job definition (serverless, weekly schedule)
├── notebooks/
│   └── sharepoint_governance.py  # Main pipeline notebook (Bronze → Silver)
├── src/
│   └── graph_client.py         # Microsoft Graph API client (MSAL auth, pagination)
├── config/
│   └── settings.py             # Catalog, schema, and secret scope constants
├── genie_trusted_queries.sql   # 10 SQL queries for the Genie Space
└── README.md
```

## Monitoring

Each pipeline run appends a row to `silver.pipeline_run_log` with counts for sites, files, duplicates, retention candidates, and a `SUCCESS` / `PARTIAL` status flag. Query this table to track data freshness and pipeline health over time.
