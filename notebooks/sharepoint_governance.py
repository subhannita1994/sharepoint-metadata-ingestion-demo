# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # SharePoint Governance Pipeline
# MAGIC **Bronze → Silver medallion** — ingests SharePoint site & file metadata
# MAGIC via Microsoft Graph API, then builds governance-ready Silver tables.

# COMMAND ----------
# SECTION 1: SETUP & AUTH

import os
import time
import requests
from datetime import datetime
from msal import ConfidentialClientApplication
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType, TimestampType,
)

# ── Config ──────────────────────────────────────────────────────────
CATALOG        = "sharepoint_governance"
BRONZE_SCHEMA  = "bronze"
SILVER_SCHEMA  = "silver"
SECRET_SCOPE   = "sp-demo"
KNOWN_SITE_ID  = "b0942d01-f60d-4413-b638-9828d7cd7a3f"
GRAPH_BASE_URL = "https://graph.microsoft.com/v1.0"

# ── Graph API Client ───────────────────────────────────────────────

class GraphClient:
    """Microsoft Graph API client using client-credentials (app-only) auth."""

    _DEFAULT_SCOPE = ["https://graph.microsoft.com/.default"]

    def __init__(self, tenant_id, client_id, client_secret, base_url):
        self.base_url = base_url.rstrip("/")
        self._app = ConfidentialClientApplication(
            client_id,
            authority=f"https://login.microsoftonline.com/{tenant_id}",
            client_credential=client_secret,
        )
        token_response = self._app.acquire_token_for_client(scopes=self._DEFAULT_SCOPE)
        if "access_token" not in token_response:
            raise RuntimeError(
                f"Graph auth failed: {token_response.get('error_description', token_response)}"
            )
        self._token = token_response["access_token"]
        self._headers = {
            "Authorization": f"Bearer {self._token}",
            "Content-Type": "application/json",
        }

    def get(self, endpoint, params=None):
        url = endpoint if endpoint.startswith("http") else f"{self.base_url}{endpoint}"
        backoff = 1
        for attempt in range(6):
            resp = requests.get(url, headers=self._headers, params=params, timeout=30)
            if resp.status_code == 429:
                retry_after = int(resp.headers.get("Retry-After", backoff))
                time.sleep(retry_after)
                backoff = min(backoff * 2, 60)
                continue
            resp.raise_for_status()
            return resp.json()
        raise RuntimeError(f"Graph API rate-limited after 6 retries: {url}")

    def paginate(self, endpoint, params=None):
        items = []
        data = self.get(endpoint, params=params)
        items.extend(data.get("value", []))
        while "@odata.nextLink" in data:
            data = self.get(data["@odata.nextLink"])
            items.extend(data.get("value", []))
        return items

    def get_all_sites(self):
        return self.paginate("/sites", params={"search": "*"})

    def get_drives(self, site_id):
        return self.paginate(f"/sites/{site_id}/drives")

    def get_items(self, drive_id):
        return self.paginate(f"/drives/{drive_id}/root/delta")

# ── Authenticate ───────────────────────────────────────────────────
TENANT_ID     = dbutils.secrets.get(SECRET_SCOPE, "tenant-id")
CLIENT_ID     = dbutils.secrets.get(SECRET_SCOPE, "client-id")
CLIENT_SECRET = dbutils.secrets.get(SECRET_SCOPE, "client-secret")

client = GraphClient(TENANT_ID, CLIENT_ID, CLIENT_SECRET, GRAPH_BASE_URL)
print("Graph API authenticated successfully.")

# COMMAND ----------
# Create catalog and schemas

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {BRONZE_SCHEMA}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SILVER_SCHEMA}")
print(f"Catalog '{CATALOG}' with schemas '{BRONZE_SCHEMA}', '{SILVER_SCHEMA}' ready.")

# COMMAND ----------
# SECTION 2a: INGEST SITES TO BRONZE

raw_sites = client.get_all_sites()
print(f"Fetched {len(raw_sites)} sites from Graph API.")

sites_rows = []
for s in raw_sites:
    sites_rows.append({
        "site_id": s.get("id"),
        "site_name": s.get("displayName") or s.get("name"),
        "site_url": s.get("webUrl"),
        "created_datetime": s.get("createdDateTime"),
        "last_modified_datetime": s.get("lastModifiedDateTime"),
        "owner_email": (s.get("createdBy") or {}).get("user", {}).get("email"),
    })

sites_schema = StructType([
    StructField("site_id", StringType()),
    StructField("site_name", StringType()),
    StructField("site_url", StringType()),
    StructField("created_datetime", StringType()),
    StructField("last_modified_datetime", StringType()),
    StructField("owner_email", StringType()),
])

df_sites = (
    spark.createDataFrame(sites_rows, schema=sites_schema)
    .withColumn("created_datetime", F.to_timestamp("created_datetime"))
    .withColumn("last_modified_datetime", F.to_timestamp("last_modified_datetime"))
    .withColumn("ingested_at", F.current_timestamp())
)

df_sites.createOrReplaceTempView("incoming_sites")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {BRONZE_SCHEMA}.sp_raw_sites (
    site_id STRING,
    site_name STRING,
    site_url STRING,
    created_datetime TIMESTAMP,
    last_modified_datetime TIMESTAMP,
    owner_email STRING,
    ingested_at TIMESTAMP
) USING DELTA
""")

spark.sql(f"""
MERGE INTO {BRONZE_SCHEMA}.sp_raw_sites AS target
USING incoming_sites AS source
ON target.site_id = source.site_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")

bronze_sites_count = spark.sql(f"SELECT COUNT(*) AS c FROM {BRONZE_SCHEMA}.sp_raw_sites").first()["c"]
print(f"Bronze sp_raw_sites: {bronze_sites_count} rows after merge.")

# COMMAND ----------
# SECTION 2b: INGEST FILES TO BRONZE

null_mime_count = 0
files_rows = []

for site_row in sites_rows:
    sid = site_row["site_id"]
    sname = site_row["site_name"]
    try:
        drives = client.get_drives(sid)
    except Exception as e:
        print(f"  Could not list drives for site '{sname}': {e}")
        continue
    for drv in drives:
        drive_id = drv["id"]
        try:
            items = client.get_items(drive_id)
        except Exception as e:
            print(f"  Could not list items for drive {drive_id}: {e}")
            continue
        for item in items:
            mime = (item.get("file") or {}).get("mimeType")
            if mime is None:
                null_mime_count += 1
                continue
            name = item.get("name", "")
            ext = os.path.splitext(name)[1].lstrip(".").lower() if "." in name else None
            files_rows.append({
                "file_id": item.get("id"),
                "file_name": name,
                "file_extension": ext,
                "size_bytes": item.get("size"),
                "created_datetime": item.get("createdDateTime"),
                "last_modified_datetime": item.get("lastModifiedDateTime"),
                "created_by_email": (item.get("createdBy") or {}).get("user", {}).get("email"),
                "last_modified_by_email": (item.get("lastModifiedBy") or {}).get("user", {}).get("email"),
                "mime_type": mime,
                "site_id": sid,
                "site_name": sname,
                "drive_id": drive_id,
                "file_path": (item.get("parentReference") or {}).get("path"),
                "web_url": item.get("webUrl"),
            })

print(f"Fetched {len(files_rows)} file records ({null_mime_count} folders skipped).")

files_schema = StructType([
    StructField("file_id", StringType()),
    StructField("file_name", StringType()),
    StructField("file_extension", StringType()),
    StructField("size_bytes", LongType()),
    StructField("created_datetime", StringType()),
    StructField("last_modified_datetime", StringType()),
    StructField("created_by_email", StringType()),
    StructField("last_modified_by_email", StringType()),
    StructField("mime_type", StringType()),
    StructField("site_id", StringType()),
    StructField("site_name", StringType()),
    StructField("drive_id", StringType()),
    StructField("file_path", StringType()),
    StructField("web_url", StringType()),
])

df_files = (
    spark.createDataFrame(files_rows, schema=files_schema)
    .withColumn("created_datetime", F.to_timestamp("created_datetime"))
    .withColumn("last_modified_datetime", F.to_timestamp("last_modified_datetime"))
    .withColumn("ingested_at", F.current_timestamp())
)

df_files.createOrReplaceTempView("incoming_files")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {BRONZE_SCHEMA}.sp_raw_files (
    file_id STRING,
    file_name STRING,
    file_extension STRING,
    size_bytes LONG,
    created_datetime TIMESTAMP,
    last_modified_datetime TIMESTAMP,
    created_by_email STRING,
    last_modified_by_email STRING,
    mime_type STRING,
    site_id STRING,
    site_name STRING,
    drive_id STRING,
    file_path STRING,
    web_url STRING,
    ingested_at TIMESTAMP
) USING DELTA
""")

spark.sql(f"""
MERGE INTO {BRONZE_SCHEMA}.sp_raw_files AS target
USING incoming_files AS source
ON target.file_id = source.file_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")

bronze_files_count = spark.sql(f"SELECT COUNT(*) AS c FROM {BRONZE_SCHEMA}.sp_raw_files").first()["c"]
print(f"Bronze sp_raw_files: {bronze_files_count} rows after merge.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Section 3 — Silver Transforms

# COMMAND ----------
# SECTION 3a: silver.site_summary

spark.sql(f"""
CREATE OR REPLACE TABLE {SILVER_SCHEMA}.site_summary
COMMENT 'One row per SharePoint site with aggregated file counts, storage usage, and activity status'
AS
SELECT
    s.site_id,
    s.site_name,
    s.site_url,
    s.owner_email,
    COUNT(f.file_id)                                           AS total_files,
    COALESCE(SUM(f.size_bytes), 0)                             AS total_size_bytes,
    ROUND(COALESCE(SUM(f.size_bytes), 0) / 1e9, 3)            AS total_size_gb,
    MAX(f.last_modified_datetime)                              AS last_file_activity_date,
    DATEDIFF(current_date(), MAX(f.last_modified_datetime))    AS days_since_last_activity,
    CASE
        WHEN DATEDIFF(current_date(), MAX(f.last_modified_datetime)) > 365
        THEN true ELSE false
    END                                                        AS is_inactive_site
FROM {BRONZE_SCHEMA}.sp_raw_sites s
LEFT JOIN {BRONZE_SCHEMA}.sp_raw_files f USING (site_id)
GROUP BY s.site_id, s.site_name, s.site_url, s.owner_email
""")

spark.sql(f"ALTER TABLE {SILVER_SCHEMA}.site_summary SET TBLPROPERTIES ('comment' = 'One row per SharePoint site with aggregated file counts, storage usage, and activity status')")
print("silver.site_summary created.")

# COMMAND ----------
# SECTION 3b: silver.file_inventory

spark.sql(f"""
CREATE OR REPLACE TABLE {SILVER_SCHEMA}.file_inventory
COMMENT 'Cleaned file metadata with staleness indicators and size categories'
AS
SELECT
    file_id,
    file_name,
    file_extension,
    size_bytes,
    created_datetime,
    last_modified_datetime,
    created_by_email,
    last_modified_by_email,
    mime_type,
    site_id,
    site_name,
    drive_id,
    file_path,
    web_url,
    ROUND(DATEDIFF(current_date(), last_modified_datetime) / 365.25, 2)
                                                          AS years_since_modified,
    CASE
        WHEN DATEDIFF(current_date(), last_modified_datetime) > 730
        THEN true ELSE false
    END                                                   AS is_stale,
    CASE
        WHEN size_bytes < 1048576 THEN 'Small'
        WHEN size_bytes BETWEEN 1048576 AND 10485760 THEN 'Medium'
        ELSE 'Large'
    END                                                   AS size_category
FROM {BRONZE_SCHEMA}.sp_raw_files
""")

spark.sql(f"ALTER TABLE {SILVER_SCHEMA}.file_inventory SET TBLPROPERTIES ('comment' = 'Cleaned file metadata with staleness indicators and size categories')")
print("silver.file_inventory created.")

# COMMAND ----------
# SECTION 3c: silver.duplicate_candidates

spark.sql(f"""
CREATE OR REPLACE TABLE {SILVER_SCHEMA}.duplicate_candidates
COMMENT 'Files with identical name and size found across multiple SharePoint sites'
AS
SELECT
    file_name,
    size_bytes,
    COUNT(DISTINCT site_id)   AS found_in_n_sites,
    COLLECT_SET(site_name)    AS site_names,
    COLLECT_SET(file_id)      AS file_ids,
    COLLECT_SET(web_url)      AS web_urls
FROM {SILVER_SCHEMA}.file_inventory
GROUP BY file_name, size_bytes
HAVING COUNT(DISTINCT site_id) > 1
ORDER BY found_in_n_sites DESC
""")

spark.sql(f"ALTER TABLE {SILVER_SCHEMA}.duplicate_candidates SET TBLPROPERTIES ('comment' = 'Files with identical name and size found across multiple SharePoint sites')")
print("silver.duplicate_candidates created.")

# COMMAND ----------
# SECTION 3d: silver.retention_candidates

spark.sql(f"""
CREATE OR REPLACE TABLE {SILVER_SCHEMA}.retention_candidates
COMMENT 'Files not modified in over 2 years with recommended retention action (Delete / Archive / Review)'
AS
SELECT
    *,
    CASE
        WHEN years_since_modified > 7 THEN 'Delete'
        WHEN years_since_modified > 4 THEN 'Archive'
        ELSE 'Review'
    END AS recommended_action
FROM {SILVER_SCHEMA}.file_inventory
WHERE is_stale = true
ORDER BY last_modified_datetime ASC
""")

spark.sql(f"ALTER TABLE {SILVER_SCHEMA}.retention_candidates SET TBLPROPERTIES ('comment' = 'Files not modified in over 2 years with recommended retention action')")
print("silver.retention_candidates created.")

# COMMAND ----------
# SECTION 3e: silver.file_type_summary

spark.sql(f"""
CREATE OR REPLACE TABLE {SILVER_SCHEMA}.file_type_summary
COMMENT 'Aggregated file count and storage by file extension'
AS
SELECT
    file_extension,
    COUNT(*)                                             AS total_files,
    SUM(size_bytes)                                      AS total_size_bytes,
    ROUND(SUM(size_bytes) / 1e9, 3)                      AS total_size_gb,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2)   AS pct_of_all_files
FROM {SILVER_SCHEMA}.file_inventory
GROUP BY file_extension
ORDER BY total_files DESC
""")

spark.sql(f"ALTER TABLE {SILVER_SCHEMA}.file_type_summary SET TBLPROPERTIES ('comment' = 'Aggregated file count and storage by file extension')")
print("silver.file_type_summary created.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Section 4 — Data Quality / Pipeline Run Log

# COMMAND ----------
# SECTION 4: PIPELINE RUN LOG

silver_files_count = spark.sql(f"SELECT COUNT(*) AS c FROM {SILVER_SCHEMA}.file_inventory").first()["c"]
dup_count = spark.sql(f"SELECT COUNT(*) AS c FROM {SILVER_SCHEMA}.duplicate_candidates").first()["c"]
ret_count = spark.sql(f"SELECT COUNT(*) AS c FROM {SILVER_SCHEMA}.retention_candidates").first()["c"]

status = "SUCCESS" if bronze_files_count > 0 and bronze_sites_count > 0 else "PARTIAL"

log_schema = StructType([
    StructField("run_timestamp", TimestampType()),
    StructField("bronze_sites_count", LongType()),
    StructField("bronze_files_count", LongType()),
    StructField("silver_files_count", LongType()),
    StructField("duplicate_candidates_count", LongType()),
    StructField("retention_candidates_count", LongType()),
    StructField("null_mime_type_count", LongType()),
    StructField("status", StringType()),
])

log_row = [{
    "run_timestamp": datetime.utcnow(),
    "bronze_sites_count": bronze_sites_count,
    "bronze_files_count": bronze_files_count,
    "silver_files_count": silver_files_count,
    "duplicate_candidates_count": dup_count,
    "retention_candidates_count": ret_count,
    "null_mime_type_count": null_mime_count,
    "status": status,
}]

df_log = spark.createDataFrame(log_row, schema=log_schema)
df_log.createOrReplaceTempView("incoming_log")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SILVER_SCHEMA}.pipeline_run_log (
    run_timestamp TIMESTAMP,
    bronze_sites_count LONG,
    bronze_files_count LONG,
    silver_files_count LONG,
    duplicate_candidates_count LONG,
    retention_candidates_count LONG,
    null_mime_type_count LONG,
    status STRING
) USING DELTA
""")

spark.sql(f"""
MERGE INTO {SILVER_SCHEMA}.pipeline_run_log AS target
USING incoming_log AS source
ON target.run_timestamp = source.run_timestamp
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")

print(f"Pipeline run logged — status: {status}")
print(f"  Sites: {bronze_sites_count} | Files: {bronze_files_count} | "
      f"Silver files: {silver_files_count} | Duplicates: {dup_count} | "
      f"Retention: {ret_count} | Skipped folders: {null_mime_count}")
