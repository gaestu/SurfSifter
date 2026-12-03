-- Favicons: deduplicated per source database and run (issue #131).
--
-- The unique index idx_favicons_dedup_source (migration 0010, #112) covered
--
--   (evidence_id, browser, source_path, COALESCE(partition_index, -1),
--    icon_sha256) WHERE icon_sha256 IS NOT NULL
--
-- It had no run_id. favicons is written with INSERT OR IGNORE, and
-- insert_favicon() returns the id of the row that is already there, so a
-- second run of the same database wrote no favicon rows while the rows of
-- the first run were still there, and its favicon_mappings pointed to the
-- rows of the first run. Ingestion deletes the favicons of its own run, and
-- favicon_mappings.favicon_id has ON DELETE CASCADE:
--
--   * ingesting the second run again left its old mappings in place (they
--     pointed to rows of the first run) and added them again
--   * ingesting the first run again deleted the mappings of the second run
--
-- The unique key becomes
--
--   (evidence_id, browser, source_path, COALESCE(partition_index, -1),
--    run_id, icon_sha256) WHERE icon_sha256 IS NOT NULL
--
-- under the name idx_favicons_dedup_source_run; idx_favicons_dedup_source is
-- dropped. An icon is stored once per source database and run. The old key
-- is stricter than the new one, so existing rows cannot violate it.
--
-- Repair of existing rows: a mapping whose run_id differs from the run_id of
-- its favicon row gets a favicon row of its own run. The row is copied once
-- per run (same values, the mapping's run_id, a note naming the row it was
-- copied from), and the mapping is pointed to the copy. Only rows with an
-- icon_sha256 can be shared like that. Rows are copied in the order of their
-- id and the run id, so the new ids do not depend on the order of the
-- mappings. Mappings of the run of their favicon row are not changed.
-- Mappings written before migration 0010 can point to the row of another
-- source database; the copy keeps that row's path and partition, as the
-- mapping did. Purge Data and ingest again to replace them.
--
-- Every statement can run again: the index statements use IF EXISTS / IF NOT
-- EXISTS, the copy is INSERT OR IGNORE on the new key, and the update only
-- changes mappings that still point to a row of another run.
--
-- Migration 0013: favicons_dedup_per_run

DROP INDEX IF EXISTS idx_favicons_dedup_source;

CREATE UNIQUE INDEX IF NOT EXISTS idx_favicons_dedup_source_run
    ON favicons(evidence_id, browser, source_path, COALESCE(partition_index, -1), run_id, icon_sha256)
    WHERE icon_sha256 IS NOT NULL;

INSERT OR IGNORE INTO favicons (
    evidence_id, run_id, browser, profile, icon_url, icon_type, width, height,
    icon_data, icon_md5, icon_sha256, last_updated_utc, last_requested_utc,
    source_path, partition_index, fs_type, logical_path, forensic_path,
    notes, created_at_utc
)
SELECT
    f.evidence_id, m.run_id, f.browser, f.profile, f.icon_url, f.icon_type,
    f.width, f.height, f.icon_data, f.icon_md5, f.icon_sha256,
    f.last_updated_utc, f.last_requested_utc, f.source_path,
    f.partition_index, f.fs_type, f.logical_path, f.forensic_path,
    COALESCE(f.notes || '; ', '')
        || 'Copied from favicon row ' || f.id || ' of run ' || f.run_id
        || ' by evidence migration 0013 (#131)',
    f.created_at_utc
FROM favicons AS f
JOIN (SELECT DISTINCT favicon_id, run_id FROM favicon_mappings) AS m
    ON m.favicon_id = f.id
WHERE m.run_id <> f.run_id
  AND f.icon_sha256 IS NOT NULL
ORDER BY f.id, m.run_id;

UPDATE favicon_mappings
SET favicon_id = (
    SELECT c.id
    FROM favicons AS f
    JOIN favicons AS c
        ON c.evidence_id = f.evidence_id
       AND c.browser = f.browser
       AND c.source_path = f.source_path
       AND COALESCE(c.partition_index, -1) = COALESCE(f.partition_index, -1)
       AND c.icon_sha256 = f.icon_sha256
    WHERE f.id = favicon_mappings.favicon_id
      AND c.run_id = favicon_mappings.run_id
)
WHERE EXISTS (
    SELECT 1
    FROM favicons AS f
    JOIN favicons AS c
        ON c.evidence_id = f.evidence_id
       AND c.browser = f.browser
       AND c.source_path = f.source_path
       AND COALESCE(c.partition_index, -1) = COALESCE(f.partition_index, -1)
       AND c.icon_sha256 = f.icon_sha256
    WHERE f.id = favicon_mappings.favicon_id
      AND f.run_id <> favicon_mappings.run_id
      AND c.run_id = favicon_mappings.run_id
);
