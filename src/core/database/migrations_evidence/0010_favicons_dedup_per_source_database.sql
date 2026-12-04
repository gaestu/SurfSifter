-- Favicons: deduplicated per source database, not per browser (issue #112).
--
-- The unique index idx_favicons_dedup covered (evidence_id, browser,
-- icon_sha256). favicons is written with INSERT OR IGNORE, and
-- insert_favicon() returns the id of the row that is already there, so an
-- icon whose content was already stored from another database got no row of
-- its own:
--
--   * the same Favicons database path on two partitions (dual boot, cloned
--     system), which Chromium Favicons copies from both since #112
--   * the same icon in the databases of two users or two profiles
--
-- The favicon_mappings of the second database then pointed to the row of the
-- first one, with that row's partition_index and source_path, so the pages of
-- one installation or user were recorded for another.
--
-- The unique key becomes
--
--   (evidence_id, browser, source_path, COALESCE(partition_index, -1),
--    icon_sha256) WHERE icon_sha256 IS NOT NULL
--
-- under the name idx_favicons_dedup_source; idx_favicons_dedup is dropped.
-- An icon is still stored once per source database. The old key is stricter
-- than the new one, so existing rows cannot violate it. Rows ingested before
-- this migration are kept as they are; ingest the run again to get the rows
-- of every database.
--
-- Migration 0010: favicons_dedup_per_source_database

CREATE UNIQUE INDEX IF NOT EXISTS idx_favicons_dedup_source
    ON favicons(evidence_id, browser, source_path, COALESCE(partition_index, -1), icon_sha256)
    WHERE icon_sha256 IS NOT NULL;

DROP INDEX IF EXISTS idx_favicons_dedup;
