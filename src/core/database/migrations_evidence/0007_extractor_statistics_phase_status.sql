-- Extractor statistics: outcome of each phase (issue #102).
--
-- Extraction and ingestion share one row per extractor and evidence. The
-- `status` column holds the combined outcome shown in Audit -> Statistics;
-- an ingestion must not report `success` when the extraction it ingested
-- ended `partial`. To combine them, the row keeps the outcome of each phase:
--
--   extraction_status  status the extraction finished with (NULL: unknown,
--                      e.g. rows written before this migration)
--   ingestion_status   NULL while the row belongs to an extraction;
--                      'running' during ingestion, then its final status
--
-- Marker migration: SQLite has no ADD COLUMN IF NOT EXISTS, so the columns
-- are added by core.database.manager._ensure_extractor_statistics_phase_columns,
-- which runs after the migrations whenever an evidence database is opened.
--
-- Migration 0007: extractor_statistics_phase_status

SELECT 1;
