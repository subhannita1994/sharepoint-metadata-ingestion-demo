-- ============================================================
-- Genie Space Trusted SQL Queries
-- Catalog: sharepoint_governance  |  Schema: silver
-- ============================================================

-- query_name: total_document_count
-- Total number of files across all SharePoint sites
SELECT COUNT(*) AS total_documents
FROM sharepoint_governance.silver.file_inventory;

-- query_name: total_storage_gb
-- Total storage used across all sites in GB
SELECT ROUND(SUM(size_bytes) / 1e9, 3) AS total_storage_gb
FROM sharepoint_governance.silver.file_inventory;

-- query_name: inactive_sites_count
-- Number of sites with no file activity in the last 12 months
SELECT COUNT(*) AS inactive_sites
FROM sharepoint_governance.silver.site_summary
WHERE is_inactive_site = true;

-- query_name: file_type_breakdown
-- File count and storage by extension, ordered by file count desc
SELECT
    file_extension,
    total_files,
    total_size_gb,
    pct_of_all_files
FROM sharepoint_governance.silver.file_type_summary
ORDER BY total_files DESC;

-- query_name: top_10_sites_by_file_count
-- Sites with the most files
SELECT
    site_name,
    site_url,
    total_files,
    total_size_gb
FROM sharepoint_governance.silver.site_summary
ORDER BY total_files DESC
LIMIT 10;

-- query_name: top_10_sites_by_storage
-- Sites using the most storage in GB
SELECT
    site_name,
    site_url,
    total_size_gb,
    total_files
FROM sharepoint_governance.silver.site_summary
ORDER BY total_size_gb DESC
LIMIT 10;

-- query_name: inactive_sites_detail
-- Full list of inactive sites with owner and last activity date
SELECT
    site_name,
    site_url,
    owner_email,
    last_file_activity_date,
    days_since_last_activity,
    total_files,
    total_size_gb
FROM sharepoint_governance.silver.site_summary
WHERE is_inactive_site = true
ORDER BY days_since_last_activity DESC;

-- query_name: duplicate_files_detail
-- All duplicate file candidates with which sites they appear in
SELECT
    file_name,
    size_bytes,
    found_in_n_sites,
    site_names,
    web_urls
FROM sharepoint_governance.silver.duplicate_candidates
ORDER BY found_in_n_sites DESC;

-- query_name: retention_candidates_by_year
-- Count of retention candidates grouped by year last modified and recommended action
SELECT
    YEAR(last_modified_datetime) AS last_modified_year,
    recommended_action,
    COUNT(*)                     AS file_count,
    ROUND(SUM(size_bytes) / 1e9, 3) AS total_size_gb
FROM sharepoint_governance.silver.retention_candidates
GROUP BY YEAR(last_modified_datetime), recommended_action
ORDER BY last_modified_year ASC, recommended_action;

-- query_name: stale_files_by_owner
-- Count of stale files (>2 years) grouped by last_modified_by_email
SELECT
    last_modified_by_email,
    COUNT(*)                         AS stale_file_count,
    ROUND(SUM(size_bytes) / 1e9, 3)  AS total_size_gb,
    MIN(last_modified_datetime)       AS oldest_file_date
FROM sharepoint_governance.silver.file_inventory
WHERE is_stale = true
GROUP BY last_modified_by_email
ORDER BY stale_file_count DESC;
