-- OS indicators: partition of the source file (issue #93).
--
-- os_indicators holds the findings of Registry Reader and macOS Plist Reader.
-- Both now read their files from every partition of an image, so a row must
-- say which partition its hive or plist was read from: two Windows
-- installations give two SOFTWARE hives at the same path.
--
-- The table gets a `partition_index` column. It is NULL on rows written
-- before this migration: they were read from the partition that was open at
-- the time, and its number was not recorded.
--
-- Marker migration: SQLite has no ADD COLUMN IF NOT EXISTS. The column is
-- added by core.database.manager._ensure_os_indicators_partition_column,
-- which runs after the migrations whenever an evidence database is opened.
--
-- Migration 0011: os_indicators_partition_index

SELECT 1;
