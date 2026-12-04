-- Jump List entries: partition in the unique key (issue #110).
--
-- The unique index idx_jump_list_entries_unique covered (evidence_id,
-- jumplist_path, entry_id). jump_list_entries is written with
-- INSERT OR REPLACE, so an entry of the same Jump List path on another
-- partition (dual boot, cloned system) silently replaced the first one:
-- only the entries of the partition ingested last remained.
--
-- The unique key becomes
--
--   (evidence_id, jumplist_path, COALESCE(partition_index, -1), entry_id)
--
-- under the name idx_jump_list_entries_unique_key; idx_jump_list_entries_unique
-- is dropped. The old key is stricter than the new one, so existing rows
-- cannot violate it. partition_index is part of the baseline table, so no
-- column has to be added.
--
-- Migration 0009: jump_list_entries_partition_key

CREATE UNIQUE INDEX IF NOT EXISTS idx_jump_list_entries_unique_key
    ON jump_list_entries(evidence_id, jumplist_path, COALESCE(partition_index, -1), entry_id);

DROP INDEX IF EXISTS idx_jump_list_entries_unique;
