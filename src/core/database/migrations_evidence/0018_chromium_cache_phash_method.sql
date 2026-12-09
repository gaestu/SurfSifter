-- Perceptual hashes of the Chromium Cache made by another method (issue #164).
--
-- Up to this version the Chromium Cache computed `images.phash` with
-- imagehash.phash (a DCT hash); the other sources that compute one use
-- core.phash.compute_phash (an average hash). The two cannot be compared, so
-- Find Similar and Clusters never matched a picture of the Chromium Cache
-- with the same picture of another source.
--
-- The hash of a picture row is written once, by the extractor that inserted
-- the row; that extractor is named in `first_discovered_by`. Up to this
-- version no code changed `phash` or `first_discovered_by` after the insert
-- (swiftbeaver changes only `rel_path` of its own rows), and an ingestion that
-- replaces its earlier rows (issue #155) removes only finds
-- (`image_discoveries`) and pictures no extractor finds any more, so a row
-- the Chromium Cache inserted keeps its name there. The Chromium Cache writes
-- one of four names into it, as the name alone or as
-- `<name>:<version>:<run id>`: cache_simple, cache_blockfile,
-- cache_blockfile_orphan, cache_appcache.
--
-- This migration empties `phash` and `phash_prefix` (taken from `phash`) of
-- those rows. It deletes no row and changes no other column. Rows of other
-- sources keep their hash. The Images tab says how many pictures have no
-- perceptual hash; its button Compute Missing Hashes computes them from the
-- copies in the case folder.
--
-- Migration 0018: chromium_cache_phash_method

UPDATE images
SET phash = NULL, phash_prefix = NULL
WHERE (phash IS NOT NULL OR phash_prefix IS NOT NULL)
  AND (
    first_discovered_by IN ('cache_simple', 'cache_blockfile', 'cache_blockfile_orphan', 'cache_appcache')
    OR first_discovered_by GLOB 'cache_simple:*'
    OR first_discovered_by GLOB 'cache_blockfile:*'
    OR first_discovered_by GLOB 'cache_blockfile_orphan:*'
    OR first_discovered_by GLOB 'cache_appcache:*'
  );
