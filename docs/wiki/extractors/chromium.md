# Chromium Family

Source: `src/extractors/browser/chromium/`

## Overview
- Scope: 17 Chromium family extractors for Chrome, Chromium, Edge, Brave, and Opera (stable plus beta/dev/canary/nightly/GX where listed in chromium/_patterns), plus embedded Chromium/CEF/CefSharp artifact recovery.
- Extraction: Uses chromium/_patterns path globs to locate profile artifacts in the file list, on all partitions; every extractor that copies an SQLite database copies its -wal/-journal/-shm beside the copy (see Extraction → SQLite journal files) and writes per-run manifests. The filesystem is not searched: without a file list a run stops with "File list required" (see Workflow and Behavior → Partitions).
- Embedded Chromium roots: the extractors also search the profiles of applications with their own Chromium (CEF/CefSharp), found in the file list by their History, Cookies, Preferences and similar files. All roots are searched with one file list query, whatever their number; a root matches only files on its own partition, and in this search its path is compared as text (`*`, `?`, `%` and `_` in it are no wildcards). Each run discovers the roots once. When it finds at least one, it writes their number to the evidence log (`Found N embedded Chromium root(s) in the file list`); above 200 roots it writes a warning in its place, because two files per folder are enough to make a root. A root whose path is too long for a file list query (more than about 40,000 bytes in the search pattern) is left out of the search. The run then names it in the run log and in manifest.json ("Embedded Chromium root on partition N not searched through the file list …") and ends `partial`. Exceptions: Cache searches every embedded root on its partition, so it misses nothing; Extensions does the same when it opens the root's partition for another extension or Preferences file. In that search of the partition the path of a root is taken as text as well: a `*`, `?` or `[` in one of its folder names stands for that character.
- Ingestion: Parses SQLite/JSON/SNSS/LevelDB artifacts, converts WebKit/Chrome timestamps to ISO 8601, and inserts into evidence DB via core.database helpers (plus cross-posts to urls/images where implemented).

## Extractors
### ChromiumHistoryExtractor
- Purpose: Extract per-visit browsing history from Chromium History databases.
- Extraction (source): History SQLite files matched via chromium/_patterns; copies WAL/journal/shm companions; multi-partition discovery via file_list.
- Ingestion (transform + store): Parses visits joined with urls via parse_history_visits, converts WebKit timestamps, inserts via insert_browser_history_rows and insert_browser_inventory, and cross-posts each visit to urls via insert_urls.
- Outputs: Extracted History DB copies, manifest.json, and extracted_files audit records.
- Special behavior: Stores transition/from_visit/visit_duration/hidden and Chromium visit/url IDs; per-visit URL events (no aggregation). From the `context_annotations` row of a visit it stores `total_foreground_duration` in milliseconds (`foreground_duration_ms`, rounded toward zero; Chromium's -1 second for a time it did not record is stored as -1000) and `page_end_reason` with its name (`page_end_reason`, `page_end_reason_name`; a code without a name is named `unknown_<code>`). Without the table or without the row of the visit both values are stored empty (NULL); without one of the two columns (an older Chromium has no `total_foreground_duration`) only that value. A value that is not a number (for `page_end_reason`: not an integer) and a foreground time outside the range of a 64-bit integer are stored empty. The table is joined only when `visit_id` is its only key column and an integer column (its declared type contains `INT`); otherwise the visits are read without it, both values are stored empty, and `processing.log` gets a warning (`visit_id is not its only key column or not an integer column`). If the query with `context_annotations` fails (a damaged table) and the query without it succeeds, the visits are read without it, both values are stored empty, and `processing.log` gets a warning (`context_annotations could not be read`) that names the file that was read (the copy in the case folder, or with a hot rollback journal the temporary copy in which it was rolled back) and the error. If the query without it fails too, no visit is read, as before, and there is no such warning. The three columns are not compared when the tags of the extractor's earlier rows are carried to the new rows: a visit ingested before the columns existed keeps its tags when the same extracted History file is ingested again.
- Notes: Uses run_id-based provenance in discovered_by; browser selection via BrowserConfigWidget.

### ChromiumCookiesExtractor
- Purpose: Extract cookie records from Chromium Cookies databases.
- Extraction (source): Cookies and Network/Cookies SQLite files via chromium/_patterns; multi-partition file_list discovery; copies WAL/journal/shm.
- Ingestion (transform + store): parse_cookies maps SameSite values, detects encrypted cookies, converts WebKit timestamps, inserts via insert_cookie_row (domain=host_key) with encrypted_value preserved.
- Outputs: Copied cookie DBs, manifest.json, and extracted_files audit records.
- Special behavior: Encrypted detection when encrypted_value present and value empty; counts encrypted cookies.
- Notes: Pure Python; no external tools required in metadata.

### ChromiumBookmarksExtractor
- Purpose: Extract bookmark URLs and folders from Chromium Bookmarks JSON.
- Extraction (source): Bookmarks files via chromium/_patterns; copied as JSON with hashes.
- Ingestion (transform + store): parse_bookmarks_json reconstructs folder paths and WebKit timestamps; inserts via insert_bookmark_row and cross-posts URL bookmarks to urls (skips javascript/data schemes).
- Outputs: Copied Bookmarks JSON files, manifest.json, and extracted_files audit records.
- Special behavior: Recursively parses folder hierarchy and records folder_path.
- Notes: Uses run_id provenance; multi-partition discovery via file_list.

### ChromiumDownloadsExtractor
- Purpose: Extract download history from Chromium History databases.
- Extraction (source): History SQLite files via chromium/_patterns "downloads" (maps to History); copies WAL/journal/shm.
- Ingestion (transform + store): parse_downloads maps state/danger_type and URL chains, converts WebKit timestamps, inserts via insert_browser_download_row, cross-posts URL chain entries to urls.
- Outputs: Copied History DBs, manifest.json, and extracted_files audit records.
- Special behavior: Uses last URL in chain as primary; deduplicates URL records per file.
- Notes: Downloads are stored in History DB (not a separate file).

### ChromiumCacheExtractor (CacheSimpleExtractor alias)
- Purpose: Extract HTTP cache entries (simple + blockfile) and carve images.
- Extraction (source): Cache/Cache_Data and Cache directories via chromium/_patterns; optional Service Worker CacheStorage via extractors.browser_patterns.get_browser_paths('cache_storage'); concurrent extraction with resume and hash mode options.
- Ingestion (transform + store): Parses simple cache headers/HTTP headers and blockfile entries, decompresses bodies (gzip/br/zstd/deflate), inserts URLs via insert_urls, images via insert_image_with_discovery, and registers inventory via insert_browser_inventory/update_inventory_ingestion_status.
- Perceptual hash of the carved images (#164): computed with `core.phash.compute_phash`, the method of Filesystem Images, the carvers and the other caches, for Simple cache, Blockfile cache (with its orphan files) and AppCache pictures alike. A picture that cannot be read or is larger than the pixel limit gets no hash. Versions before #164 used another method (`imagehash.phash`), so their pictures were never found similar to the same picture from another source. When the evidence database of such a case is opened, the hashes of the pictures the Chromium Cache stored first are removed; **Images → Compute Missing Hashes** computes them again from the stored copies. A picture that is already stored when the Chromium Cache finds it keeps the hash it has.
- Outputs: Run-id subdirectory with manifest.json (and manifest.partial.json during resume), extracted cache files, carved_images output, and extracted_files audit records.
- Output folders: every cache folder of the evidence is copied into a folder of its own, `<run>/p<partition>_<browser>_<profile>/<id>/`, because the files of a cache have the same names in every cache folder. `<id>` is 32 hex characters of a SHA-256 hash of the path of the cache folder in the evidence; `manifest.json` has the path of each file in the evidence (`logical_path`) next to its place in the output (`extracted_path`). Runs of versions up to 0.5.0-beta have an id of 8 characters, and an unfinished run of such a version keeps it when it is continued. `manifest.partial.json` records the length of the ids of its run (`cache_dir_id_length`), and a continued run goes on with that length.
- Special behavior: Auto-detects cache format; uses index files to populate last_used_time for timeline correlation. The partitions to search come from the file list, for the disk cache and for Service Worker CacheStorage (each only when selected; a partition is searched for every selected kind). Without a file list the run stops with "File list required" (status `error`). If the file list has no cache entry for the selected kinds, nothing is found and no partition is searched. If a file list query fails, the run stops with status `error` and a note in the manifest, and the open partition is not searched in its place. A resumed run that fails this way keeps its manifest.partial.json, so the reason is only in the evidence log. Ingest Results refuses a run that ended with an error. A partition that cannot be opened is skipped and the run ends `partial` (see Workflow and Behavior → Partitions); the worker threads check that they opened the partition that was asked for, and when none of them can open it, the files not copied are skipped the same way (`skipped_files`). Cache files that fail to copy are named under `failed_files` with their error, with one note per partition (`Failed to copy N cache file(s) on partition P: the error of each file is listed under failed_files`), and the run ends `partial`. For an embedded Chromium root, the cache folders below it (`Default/Cache/Cache_Data`, `Cache`, …) are copied, and the cache files lying directly in the root (CEF/CefSharp flat layout: `index`, `data_0` … `data_3`, `f_*`, entry files and `index-dir/the-real-index`), only when the root holds `index`, `data_0` … `data_3` or an `f_` file with six hex digits (otherwise the run log says so). Other files of the root (History, Cookies, Local Storage, …) are not copied.
- Notes: Optional brotli/zstandard dependencies; hash mode can be deferred to ingestion.

### ChromiumMediaHistoryExtractor (MediaHistoryExtractor alias)
- Purpose: Extract browser media playback history — videos watched, audio played, watch time, session metadata, and album artwork.
- Extraction (source): Media History SQLite databases from Chrome, Edge, Brave, Opera, and Vivaldi User Data profiles; supports multi-partition discovery via file_list.
- Extraction (behavior): Copies Media History databases with companions to per-run output directory with manifest.json.
- Ingestion (transform + store): Parses playback, playbackSession, origin, and mediaImage tables; converts WebKit timestamps (microseconds since 1601-01-01) to UTC ISO; inserts into media_playbacks, media_sessions, and images (album artwork with SHA256 hashing); cross-posts media origins to urls.
- Outputs: manifest.json plus copied Media History databases; media_playbacks, media_sessions, images, and urls entries.
- Notes: Album art extracted from mediaImage table and indexed by SHA256; no Firefox support (Firefox stores media state in session storage); WebKit microsecond timestamp precision preserved.

### ChromiumAutofillExtractor
- Purpose: Extract autofill entries, profiles, credentials, credit cards, and search engines.
- Extraction (source): Web Data and Login Data SQLite files via get_artifact_patterns("autofill"); copied with hashes.
- Ingestion (transform + store): Parses multiple tables (autofill, profiles, logins, keywords, credit_cards, Edge-specific tables, token tables), converts WebKit/Unix timestamps, inserts via insert_autofill_entries, insert_autofill_profiles, insert_credentials, insert_credit_cards, insert_search_engines, insert_autofill_profile_tokens, insert_autofill_block_list_entries.
- Outputs: Copied Web Data/Login Data DBs, manifest.json, and extracted_files audit records.
- Special behavior: Stores encrypted password_value/card data; loads insecure/breached/password_notes metadata when present; the ingestion replaces the extractor's earlier rows.
- Notes: Uses get_artifact_patterns from chromium/_patterns; supported browsers are CHROMIUM_BROWSERS keys.

### ChromiumPermissionsExtractor
- Purpose: Extract site permissions from Chromium Preferences files.
- Extraction (source): Preferences JSON via get_artifact_patterns("permissions") (filters filename "Preferences"); copied with hashes.
- Ingestion (transform + store): Parses profile.content_settings.exceptions, normalizes permission types/values, converts WebKit timestamps for expiration/last_modified, inserts via insert_permissions, and cross-posts origin URLs to urls.
- Outputs: Copied Preferences files, manifest.json, and extracted_files audit records.
- Special behavior: Skips non-permission entries by coercing setting values; records raw_type/raw_value and expires_type.
- Notes: An ingestion replaces the permissions and URLs this extractor wrote before for the evidence (see Extraction → What an ingestion does with the earlier rows).

### ChromiumFaviconsExtractor
- Purpose: Extract favicon icons and top sites data.
- Extraction (source): Favicons and Top Sites SQLite DBs via get_artifact_patterns("favicons"/"top_sites"); copies DBs and companion WAL/journal/shm.
- Ingestion (transform + store): Parses favicon_bitmaps/favicons/icon_mapping and top_sites/thumbnails, hashes icons, inserts via insert_favicon_with_status/insert_favicon_mappings/insert_top_sites (an icon is stored once per source database and run and counted once, #116, #131; an ingestion replaces the favicons and mappings this extractor wrote before, of every run), cross-posts favicon images to images table and URLs to urls.
- Outputs: Copied DBs, manifest.json, icon files under output_dir/icons/, and extracted_files audit records.
- Special behavior: Skips icons > 1MB; deduplicates icons via SHA256 within one source database and run (browser, path, partition and run, #131), so the same icon in two databases, for example the same path on two partitions, gets a row for each; copies a database at the same path on two partitions from both, named with `_p<partition>_`; computes pHash for images table.
- Notes: Supports legacy thumbnails table; uses WebKit timestamp conversion for favicon times.

### ChromiumExtensionsExtractor
- Purpose: Extract extension inventory and related script files.
- Extraction (source): Preferences (extensions.settings) and Extensions/{id}/{version}/manifest.json; copies manifest and referenced JS (background/content/service worker), hashes files.
- Ingestion (transform + store): Computes permission risk via calculate_risk_level, matches known extensions, and inserts via insert_extensions with runtime state from Preferences.
- Outputs: Per-extension directories with manifest/scripts (`<browser>_<profile>_p<partition>_<hash>_<extension id>_<version>`), copied Preferences JSON (`<browser>_<profile>_p<partition>_<hash>_Preferences.json`, once per partition, hashed), manifest.json, and extracted_files audit records with the evidence path and partition of each extension manifest, script and Preferences copy.
- Special behavior: Merges Preferences state (enabled, install_time, disable_reasons, install_location) only into extensions of the same profile folder on the same partition; the same extension at the same path on two partitions, or under two users with the same profile name, is kept as two extensions, each with its own Preferences data and copies; script paths are read relative to the extension folder (a leading `/` too); a script path that leaves the extension's output folder or is not valid is not copied (failed copy, run `partial`); script paths that give the same output name get numbered names; host_permissions inferred for MV2.
- Scripts that are not copied: every script the manifest names that was tried is in `extracted_scripts` of its extension, in `missing_scripts`, or in a `files` entry with `copy_status: error` (after a cancel, the scripts not tried yet are in none of them). For this extractor, `partial` means that something on the evidence was not copied completely: a script that is on the evidence could not be read or written, a script path was refused, an extension or a Preferences file could not be copied, a partition could not be read, or an embedded root was not searched; a script that was not found on the evidence does not make the run `partial`. A script that is on the evidence but cannot be read, or whose copy cannot be written, is a failed copy: a note and a warning in the run log with its evidence path and partition, a `files` entry with `copy_status: error` and the error, an `extracted_files` row with status `error`, a failed file in Audit → Statistics, and the run ends `partial`. A copy never writes over a file that the same run wrote: a script whose output path is taken by the copy or folder of another script is a failed copy, and the other copy is not touched. A copy left in the output folder by an earlier run is replaced. A partly written copy is removed; if it cannot be removed, its entry names the file that was left. A script that was not found on the evidence (it could not be read and is not in the file list) is listed under `missing_scripts` of its extension, under `extensions` in the run's `manifest.json` in the output folder (path as the extension's manifest gives it, evidence path, partition, script type, `listed_as_deleted`, the read error), and in one run log line per extension (the number, at most five paths); the status of the run does not change, and nothing is written to the database. How it is decided: a script that cannot be read is on the evidence if the filesystem finds it as a file (`stat`; a folder at the path counts as not found), or if the file list has a row of it on the extension's partition that is not deleted. On an E01 image both a missing file and a read error raise the same error, so the file list decides there. A script with only deleted rows in the file list is missing, with `listed_as_deleted: true`; it is not recovered. If the file list cannot be read for this check, the script counts as a failed copy. Limits: a file that is on the evidence, is not in the file list (for example after a file list that ended `partial`) and cannot be opened by its path is recorded as missing; the file list is searched for the file name as the manifest gives it and in lower case, so a script whose name on the disk has another case, and that cannot be read, is recorded as missing; on a case-sensitive file system a missing `BG.js` next to a listed `bg.js` is reported as a failed copy, not as missing. A cancel while the scripts of the last extension are copied ends the run `cancelled`.
- Notes: Uses known_extensions reference list and risk classification helpers.

### ChromiumConfigExtractor
- Purpose: Extract curated browser/profile configuration facts from Chromium Preferences and Local State JSON files.
- Extraction (source): Profile-level Preferences files via get_artifact_patterns(browser, "preferences") and user-data-root Local State files via get_artifact_patterns(browser, "local_state"); supports multi-partition discovery via file_list.
- Ingestion (transform + store): Parses an allowlist of investigator-useful profile, startup/homepage, search, download, security/privacy, account/sync, extension/runtime, and Local State profile inventory keys; inserts rows into browser_config with source/profile/partition provenance.
- Outputs: Copied JSON config files, manifest.json, extracted_files audit records, browser_inventory rows, and browser_config rows.
- Special behavior: Stores arrays/objects with deterministic JSON serialization; records malformed JSON and unexpected allowlisted value types as extraction warnings; keeps Local State distinct from profile Preferences with config_type=local_state and no profile.
- Notes: Owns Chromium browser_config ingestion so extension extraction no longer duplicates selected Preferences rows.

### ChromiumSyncDataExtractor
- Purpose: Extract sync account and device metadata from Preferences.
- Extraction (source): Preferences JSON via get_artifact_patterns("preferences"); copied with hashes and preview counts for accounts/devices.
- Ingestion (transform + store): Parses account_info/google.services/sync and sync.devices, converts Chrome timestamps, inserts into sync_data and synced_devices (with optional raw_data if include_raw).
- Outputs: Copied Preferences files, manifest.json, and extracted_files audit records.
- Special behavior: Updates synced_types and last_sync_time across accounts. An ingestion replaces the earlier rows of the extractor (sync_data, synced_devices, browser_inventory, schema warnings) in one transaction: if writing fails, nothing is written, the rows of the earlier ingestion stay and the ingestion ends with error; a cancelled ingestion writes nothing and ends with cancelled. Values the database cannot store as they are (invalid characters, numbers too large) are stored as text. An unexpected error while the files of the file list are prepared ends the extraction with error.
- Notes: Uses _chrome_timestamp_to_iso for Windows-epoch timestamps.

### ChromiumTransportSecurityExtractor
- Purpose: Extract HSTS entries from TransportSecurity files.
- Extraction (source): TransportSecurity JSON via get_artifact_patterns("transport_security"); copied with hashes.
- Ingestion (transform + store): Parses sts list with hashed_host, timestamps, and flags; inserts via insert_hsts_entries; cross-references hashed domains against urls/bookmarks to populate decoded_host.
- Outputs: Copied TransportSecurity files, manifest.json, and extracted_files audit records.
- Special behavior: hashed_host is SHA256+Base64; decoded_host populated via cross-reference with known domains. Only the `sts` entries are read (`entry_type` `HSTS`). One `hsts_entries` row per hashed host, file path and partition: the same profile path on two partitions gives a row for each. Rows ingested before this column existed have `entry_type` NULL; a later run replaces such a row for the same host, file path and partition, as it replaces the rows of an earlier run. A hashed host repeated within one file keeps the last entry.
- Notes: The ingestion replaces the extractor's earlier rows in hsts_entries.

### ChromiumSessionsExtractor
- Purpose: Extract session/tab state from SNSS session files.
- Extraction (source): Session files via get_artifact_patterns("sessions") including legacy Current/Last files and Sessions/Session_* and Tabs_*; copied with hashes and timestamp suffixes preserved.
- Ingestion (transform + store): parse_snss_data builds windows/tabs/history, maps transition types, inserts via insert_session_windows/insert_session_tabs/insert_session_tab_histories, and cross-posts URL events to urls.
- Outputs: Copied SNSS files, manifest.json, and extracted_files audit records.
- Special behavior: Creates synthetic window if none parsed; preserves referrer, original_request_url, post data, and HTTP status in history records. A failed file list query stops the run with status `error` (reason in the manifest and the evidence log); such a run is not reused by Run All, so the next run extracts again, and Ingest Results refuses it. A partition that cannot be opened, a session file that cannot be copied, or an embedded Chromium root whose path is too long for a file list query gives status `partial` with a note.
- Notes: Cross-posting skips about:/chrome:/chrome-extension:/javascript:/data schemes.

### ChromiumBrowserStorageExtractor
- Purpose: Extract Local Storage, Session Storage, and IndexedDB from Chromium profiles.
- Extraction (source): Storage directories via get_artifact_patterns("local_storage"/"session_storage"/"indexeddb"); copies directories with file counts/sizes to output_dir.
- Ingestion (transform + store): Requires ccl_chromium_reader; parses LevelDB-based storage, inserts via insert_local_storages/insert_session_storages/insert_indexeddb_database/insert_indexeddb_entries, extracts IndexedDB blob images via insert_image_with_discovery, and inserts storage origins to urls.
- Outputs: Copied storage directories, manifest.json, optional indexeddb_images directory, and extracted_files audit records.
- Special behavior: Configurable excerpt_size/include_deleted/extract_images; parses and normalizes origin URLs (including IndexedDB origin format).
- IndexedDB: one `indexeddb_databases` row per database (origin as URL, e.g. `https://example.com`; the stored identifier such as `https_example.com_0` in `notes`; object store names; number of records) and one `indexeddb_entries` row per record pointing at it. Keys are written decoded (text, numbers, dates in UTC ISO 8601, binary as `0x…`, arrays as JSON); a key that is not text has `key_type=<type>` in `notes`. A database and its records are written together; one that cannot be written is named in the run log, counted as failed, and the ingestion ends `partial`.
- Images in IndexedDB values: saved as `<run id>/indexeddb_images/<sha256 prefix>.<ext>` in the output folder, discovery source `browser_storage_indexeddb` with the IndexedDB folder (`fs_path`), partition, origin (`cache_url`), `<origin identifier>/<database>/<object store>/<key>` (`cache_key`) and browser, profile, database, object store, key and key type (`source_metadata_json`).
- Notes: Ingestion aborts with error if LevelDB dependency is missing.

### ChromiumEmbeddedArtifactsExtractor
- Purpose: Extract debug.log and related artifacts from embedded Chromium/CEF/CefSharp applications found outside standard browsers.
- Extraction (source): debug.log files discovered near embedded Chromium root paths detected via fingerprinting (configuration files, cache structure signals) using file_list table.
- Extraction (behavior): Uses signal-based detection to identify non-browser CEF/CefSharp instances; looks for debug.log in each root, one folder below it and in its parent folder, matching the root paths literally (a `%`, `_` or `*` in a folder name is no wildcard); copies debug.log files with collision-safe filenames (partition index + MD5 hash prefix). A root whose path is too long for a file list query is left out with a note, and the run ends `partial` (see Overview).
- Ingestion (transform + store): Parses Chromium debug.log format, extracting CONSOLE source URLs and navigation events with timestamps; inserts into urls with discovered_by="embedded_debuglog" and provenance="embedded_chromium_debuglog".
- Outputs: manifest.json plus copied debug.log files; urls and process_log entries.
- Notes: Requires the file list like the other Chromium extractors (without one: "File list required", status `error`); recovers thousands of JavaScript execution origins unique to debug.log; returns status="skipped" if no embedded roots found.

### ChromiumSiteEngagementExtractor
- Purpose: Extract site engagement metrics (user interaction scores, visit counts) and media engagement data from Chromium Preferences JSON.
- Extraction (source): Preferences JSON files from Chrome, Edge, Brave, Opera, and Vivaldi profiles; supports multi-partition discovery via file_list.
- Extraction (behavior): Copies Preferences files with collision-safe filenames (partition + MD5 hash prefix) into per-run output directory with manifest.json.
- Ingestion (transform + store): Parses profile.content_settings.exceptions.site_engagement and media_engagement JSON keys; extracts rawScore, lastEngagementTime, visits, mediaPlaybacks, and displayName per origin; inserts into site_engagements and media_engagements; cross-posts unique site origins to urls.
- Outputs: manifest.json plus copied Preferences files; site_engagements, media_engagements, browser_inventory, and urls entries.
- Notes: High-engagement sites are prioritized by browsers for offline support and notifications; forensically useful for identifying frequently-used sites beyond history.

## Patterns
- File/path patterns: CHROMIUM_BROWSERS lists Windows/macOS/Linux profile roots for Chrome/Chromium/Edge/Brave/Opera (including beta/dev/canary/nightly/GX), with PROFILE_PATTERNS of Default/Profile */Guest/System Profile; CHROMIUM_ARTIFACTS includes History, Cookies (+ Network/Cookies), Bookmarks, Web Data/Login Data, Preferences, Local State, Sessions (legacy + Sessions/Session_* and Tabs_*), Media History, Favicons/Top Sites, Sync Data, TransportSecurity, Cache/Cache_Data and Cache, and storage directories.
- Browser selection (#142): the Configure dialog of every Chromium extractor with a browser selection has a checkbox for each of the 14 browsers of CHROMIUM_BROWSERS (Google Chrome, Chrome Beta, Dev and Canary, Chromium, Microsoft Edge, Edge Beta, Dev and Canary, Brave, Brave Beta and Nightly, Opera, Opera GX). A browser that is not selected is not searched. All are checked by default, so Configure → OK without a change searches the same browsers as an extractor that was never configured. **Chromium Cache** checks only the stable channels by default (Chrome, Chromium, Edge, Brave, Opera, Opera GX), and an unconfigured run searches the same six. Before #142 the dialog showed only Chrome, Edge, Opera and Brave: after Configure → OK the other ten were not searched, and an unconfigured Chromium Cache run searched Chrome, Edge, Opera and Brave only. The dialog result is kept for the session only, on the extractor; it is not saved with the case.
- Notes: Opera uses flat profile structure (no Default/Profile * prefix). CacheStorage patterns are not in CHROMIUM_ARTIFACTS and are discovered via extractors.browser_patterns.get_browser_paths('cache_storage') when enabled.
