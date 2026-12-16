# Media

Source: `src/extractors/media/`

## Overview
- Scope: Filesystem image extraction plus image carving (Foremost, Scalpel).
- Extraction: FilesystemImages copies images discovered via `file_list`; carvers run external tools against mounted/EWF sources.
- Ingestion: Computes perceptual hashes/EXIF and stores images with discovery records in the evidence DB; writes extracted_files audit records when available. The ingestion writes no thumbnails; the Images tab and the reports make their own (#172). Cases ingested by an earlier version can have a `thumbnails` folder in the output folder of the extractor, written by the ingestion of that time; the ingestion leaves it as it is. A picture that cannot be decoded keeps its MD5 and SHA-256 and gets a note that says why it has no perceptual hash (#197; see "Images without a perceptual hash" on the [[features/images/Overview|Images tab]] page).

## Extractors
### FilesystemImagesExtractor
- Purpose: Extract image files from the evidence filesystem with path/timestamp context.
- Extraction (source): Evidence filesystem; discovery requires the `file_list` table and does not generate it. Without a file list the run stops with status `error` and "File list required", like the browser extractors (see Workflow and Behavior → File list); run **File List** first. If the file list cannot be read because of a database error, or the evidence or case database cannot be opened, the run stops with status `error` and `File list discovery for images failed (database error): …`. A cancel while the file list is read ends the run with `cancelled`. In all three cases `manifest.json` is written with the reason, nothing is extracted, and **Run All** extracts again (#123). When the file list has no matching image, the run ends with `ok`, the note `No image in the file list matches the selected formats, patterns and size limits (deleted files are not searched)` and **Audit → Statistics** `SUCCESS` with 0 files.
- Extraction (selection): Filters by extension list (config or `SUPPORTED_IMAGE_EXTENSIONS`), include/exclude glob patterns, and min/max size; normalizes Windows backslashes for pattern matching.
- Extraction (processing): Copies files to `output_dir/extracted`, computes MD5/SHA256, records MACB timestamps/inode, optional signature verification, and skips sparse/OneDrive placeholders (files that read as no data or as zeros; only their count is given, under `sparse_files`).
- Files that Windows stores compressed: Windows 10 and later keep many files compressed through the Windows Overlay Filter (WOF), for example the apps of the Microsoft Store under `Program Files/WindowsApps` and files that CompactOS or `compact /exe` compressed. The data of such a file is in its stream `WofCompressedData`; its ordinary data reads as zeros, so these pictures used to be skipped as sparse (about 500 per image on Windows 10 and 11). On NTFS they are now read from that stream and decompressed (XPRESS4K, XPRESS8K, XPRESS16K, LZX, with `libfwnt-python`). The copy and its MD5/SHA256 are those of the decompressed content, the file as Windows gives it. Its entry under `files` in `manifest.json` has `stored_as` (`wof_xpress4k`, `wof_xpress8k`, `wof_xpress16k` or `wof_lzx`), `stored_compressed` gives the count, and the run log says `… N decompressed from WOF`. A WOF file whose content cannot be read (stored in a WIM file by WIMBoot, an unknown algorithm, damaged data) is a failed copy: it is listed under `failed_files` with the reason and the run ends with `partial`.
- Pictures in an alternate data stream: the file list has a row of its own for a stream of an NTFS file (`notes.txt:x.jpg`), and a stream whose name ends like a picture is taken. Its copy is the content of the stream. Before, the content of the file itself (`notes.txt`) was copied and recorded under the path of the stream.
- Outputs: `manifest.json`, `files_to_extract.csv`, `discovery_summary.json`, extracted files under `extracted/`, plus `extracted_files` audit rows.
- Ingestion (transform + store): Loads manifest, computes pHash/EXIF via `ParallelImageProcessor`, inserts/enriches via `insert_image_with_discovery` (images + image_discoveries), updates manifest ingestion stats.
- Partitions and failures: each image is read from the partition the file list gives for it. A partition that cannot be opened, or that opens as another partition, is skipped: a note `Skipped N image(s) on partition P: …`, the images under `skipped_files`, and the run ends with `partial` (see Workflow and Behavior → Partitions). An image that cannot be copied also makes the run end with `partial`: one note `Failed to copy N image(s); they are listed under failed_files`, and the images under `failed_files` (path, partition, inode, reason). **Audit → Statistics** shows `PARTIAL`; the run is still ingested. Before, such a run ended with `success`, and the images were only counted in `error_count`. A copy that fails while it is written (a read error in the evidence, a full disk) removes its partly written file, so `extracted/` holds only the files of the manifest; a file that cannot be removed is named in the reason. The worker threads of the parallel copy open the partition with the same check: if none of them can open it, or it opens as another partition, its images are skipped as above (#228).
- Kind of evidence: an image and a folder are handled alike. A file list row of another partition of a folder (which has one file system) is skipped with a note and listed under `skipped_files`, as in every other extractor; before, Filesystem Images left it out without a word. Rows of a folder without a partition number keep `partition_index: -1`.
- Partition records: every entry under `files` in `manifest.json` has `partition_index`, the partition the image was read from, and its `extracted_files` row and `files_to_extract.csv` row give the same partition. A file list row without a partition number (-1, older file lists only) is read from the automatically selected partition: its entry and `extracted_files` row record that partition, the entry keeps `listed_partition_index: -1`, and `files_to_extract.csv` keeps -1. The same path on two partitions is copied twice, into `partition_1/…` and `partition_2/…`, and recorded with partition 1 and partition 2. Ingestion stores the partition in `image_discoveries.partition_index`. An image with the same content at the same path on two partitions is one image with one discovery per partition. Before, its `extracted_files` rows both named the last partition, and only the first discovery was kept (#122). Rows ingested before that change have no partition, and neither has their `manifest.json`; purge the data, then extract and ingest again to fill it.
- Notes: Parallel extraction is supported for `PyEwfTskFS` with multiple workers; run IDs are generated per extraction run.

### ForemostCarverExtractor (slow)
- Purpose: Carve deleted images from unallocated space using Foremost.
- Extraction (source): Runs `foremost` on mounted paths or EWF images (via ewfmount when available) with a generated config from `DEFAULT_FILE_TYPES` signatures.
- Extraction (processing): Writes to `carved/`, collects carved files by image extension, verifies with Pillow, computes MD5/SHA256, and builds a validated manifest.
- Outputs: `manifest.json`, `carved/` tree, `carver.conf`, and `carved/audit.txt` when produced by Foremost.
- Records: `ewfmount` (mount of the E01), `foremost` and `fusermount` (unmount) each have a `process_log` row per call (extractor names `foremost_carver:ewfmount`, `foremost_carver:foremost`, `foremost_carver:fusermount`) with command, path, version, exit code and error output; `tool_calls` in `manifest.json` names them with the ids of the rows. A mount that fails or does not end within 5 minutes is recorded, and the E01 is read directly; nothing is unmounted then, unless the stopped ewfmount left a mount behind. The unmount has 1 minute; a failed unmount is recorded and logged with the folder that stays mounted.
- Ingestion (transform + store): `run_image_ingestion` computes pHash/EXIF and inserts/enriches images via `insert_image_with_discovery`; manifest updated with ingestion stats.
- Notes: Records `extracted_files` audit rows with byte offsets derived from Foremost audit data; requires the `foremost` tool.

Pay attention this extractor is working single threathed an is slow for that reason.

### ScalpelExtractor (experimental)
- Purpose: Carve deleted images from unallocated space using Scalpel.
- Extraction (source): Runs `scalpel` on mounted paths or EWF images (via ewfmount when available) using a config file (default `default.conf` or configured).
- Extraction (processing): Writes to `carved/`, collects carved files by image extension, verifies with Pillow, computes MD5/SHA256, and builds a validated manifest.
- Outputs: `manifest.json`, `carved/` tree, and `carver.conf` (copy of the config used).
- Records: as Foremost Carver: `process_log` rows for `ewfmount`, `scalpel` and `fusermount` (extractor names `scalpel:<program>`), named in `tool_calls` of `manifest.json`.
- Ingestion (transform + store): `run_image_ingestion` computes pHash/EXIF and inserts/enriches images via `insert_image_with_discovery`; manifest updated with ingestion stats.
- Notes: Records `extracted_files` audit rows with offsets stored in manifest entries; requires the `scalpel` tool.

Pay attention:
- this extractor is working single threathed an is slow for that reason.
- this extractor is configured loosely and may produce a lot of junk data

## Patterns
- File/path patterns: FilesystemImages supports case-insensitive `fnmatch` include/exclude globs; carving uses signature patterns from Foremost `DEFAULT_FILE_TYPES` and Scalpel `default.conf` (magic headers/footers + max sizes).
