-- Whether the run of an investigator download verified TLS certificates
-- (issue #183).
--
-- A download run can be started with "Do not verify TLS certificates". A
-- file downloaded so cannot be shown to come from the server named in its
-- URL, so the rows say what the run was set to:
--
--   download_audit.tls_verified   one row per requested URL
--   downloads.tls_verified        the row of the download in the Download tab
--
-- 1 = the run verified TLS certificates, 0 = it did not. Rows written before
-- this migration keep NULL: it is not known what they were.
--
-- Marker migration: SQLite has no ADD COLUMN IF NOT EXISTS. The columns are
-- added by core.database.manager._ensure_download_tls_verified_columns, which
-- runs after the migrations whenever an evidence database is opened.
--
-- Migration 0019: download_tls_verified

SELECT 1;
