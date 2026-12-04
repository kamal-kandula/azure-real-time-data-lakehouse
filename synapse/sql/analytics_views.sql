-- Run in a Synapse SQL pool after registering the curated Parquet path.
-- Replace the storage URL and credential with your workspace-managed identity.
CREATE OR ALTER VIEW dbo.vw_daily_event_source AS
SELECT
    CAST(event_date AS date) AS event_date,
    CAST(source AS varchar(100)) AS source,
    CAST(event_count AS bigint) AS event_count
FROM OPENROWSET(
    BULK 'https://<storage-account>.dfs.core.windows.net/<container>/gold/',
    FORMAT = 'PARQUET'
) AS rows;
