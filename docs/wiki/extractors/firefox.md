# Firefox Family

Source: `src/extractors/browser/firefox/`

## Overview
- Scope: Firefox family extractors for Firefox, Firefox ESR (label-only), and Tor Browser using firefox/_patterns.
- Extraction: Uses firefox/_patterns glob paths for profile/cache roots to locate artifacts in the file list, on all partitions; most extractors copy SQLite/JSON/LZ4 artifacts (plus WAL/journal/shm when present) and write per-run manifests. The filesystem is not searched: without a file list a run stops with "File list required" (see Workflow and Behavior → Partitions).
- Ingestion: Parses Firefox artifacts (places.sqlite, cookies.sqlite, sessionstore.jsonlz4, etc.), converts PRTime/epoch timestamps, and inserts into evidence DB tables via core.database helpers (plus urls/images integrations where implemented).

## Extractors
### FirefoxHistoryExtractor
- Purpose: Extract per-visit browsing history from Firefox-based profiles.
- Extraction (source): places.sqlite via firefox/_patterns ("history") with WAL/journal/shm companions; supports file_list discovery and multi-partition.
- Ingestion (transform + store): parse_history_visits joins moz_historyvisits+moz_places and moz_inputhistory, converts PRTime to ISO, inserts via insert_browser_history_rows and insert_browser_inventory, and aggregates unique URLs into urls via insert_urls.
- Outputs: Copied DBs + manifest.json + extracted_files audit records; browser_inventory entries; urls table entries.
- Special behavior: Builds per-visit notes (visit_type, frecency, hidden, typed_input, from_visit) and aggregates first/last seen timestamps by URL.
- Notes: Browser selection via BrowserConfigWidget; supports Firefox/ESR/Tor.

### FirefoxCookiesExtractor
- Purpose: Extract cookie records from Firefox-based profiles.
- Extraction (source): cookies.sqlite via firefox/_patterns ("cookies") with WAL/journal/shm companions; supports file_list discovery and multi-partition.
- Ingestion (transform + store): parse_cookies handles moz_cookies or legacy cookies table, maps SameSite values, parses originAttributes (container/private/FPI), converts PRTime/Unix times, inserts via insert_cookie_row and insert_browser_inventory.
- Outputs: Copied DBs + manifest.json + extracted_files audit records; browser_inventory entries.
- Special behavior: Marks cookies as unencrypted (Firefox cookies are plaintext); captures originAttributes fields (user_context_id, private_browsing_id, first_party_domain, partition_key).
- Notes: Browser selection via BrowserConfigWidget; supports Firefox/ESR/Tor.

### FirefoxBookmarksExtractor
- Purpose: Extract bookmarks and bookmark backups.
- Extraction (source): places.sqlite and bookmarkbackups/*.jsonlz4 via firefox/_patterns; copies WAL/journal/shm for SQLite files and records backup metadata.
- Ingestion (transform + store): parse_bookmarks builds folder paths from moz_bookmarks/moz_places; parse_bookmark_backup decompresses mozLz4 JSON backups; inserts via insert_bookmark_row and cross-posts URLs to urls.
- Outputs: Copied DBs/backup files + manifest.json + extracted_files audit records; urls table entries.
- Special behavior: Tracks source_type (live vs backup) and backup_date in provenance; skips javascript/data URLs for urls table.
- Notes: Requires lz4 module to parse jsonlz4 backups; supports Firefox/ESR/Tor.

### FirefoxDownloadsExtractor
- Purpose: Extract download history from Firefox-based profiles.
- Extraction (source): places.sqlite via firefox/_patterns ("downloads") with WAL/journal/shm companions; supports file_list discovery and multi-partition.
- Ingestion (transform + store): parse_downloads reads moz_annos (modern) or moz_downloads (legacy), maps state/danger_type and timestamps, inserts via insert_browser_download_row and insert_browser_inventory, and cross-posts download URLs to urls.
- Outputs: Copied DBs + manifest.json + extracted_files audit records; browser_inventory entries; urls table entries.
- Special behavior: Adds notes for deleted downloads and includes referrer/mime_type when available.
- Notes: Downloads are stored in places.sqlite (same file as history).

### FirefoxCacheExtractor (CacheFirefoxExtractor alias)
- Purpose: Extract Firefox cache2 HTTP cache entries and carve images.
- Extraction (source): cache2/entries/* via firefox/_patterns ("cache"); uses file_list discovery and icat/concurrent/sequential strategies; writes manifest.part-*.jsonl and manifest.json. If the evidence has no file list ("File list required"), if the file list query fails, or if the evidence database cannot be opened, the run stops with status `error`: the reason is in the evidence log and as a note in `manifest.partial.json` of the run, and no `manifest.json` is written, so that an earlier run can still be ingested. A cancel, during the discovery or while the files are copied, ends the run with status `cancelled` in the same way: `manifest.partial.json` lists the files copied before the cancel, and the run is neither reused nor ingested. An unexpected error while the files are copied ends the run with status `error` in the same way: `manifest.partial.json` lists the files recorded before the error and has the notes, `skipped_files` and `failed_files` recorded before the copy, and a note with the error (`Extraction failed: <error type>: <message>`).
- Partitions: cache files are copied from every partition. With SleuthKit `icat` a file is read at the offset of its partition; a partition whose offset is not known is skipped. Without `icat` (`extraction_mode` `sequential` or `concurrent`) the files are read by path, one partition after the other: the files of the open partition from the open filesystem, the files of another partition from that partition, which is opened for them and closed again. With `icat`, a file for which the file list has no inode is read by path from its own partition in the same way. Inode `0` counts as no inode: on NTFS it is the `$MFT`, not the cache file. A partition that cannot be opened is skipped: a note, the files under `skipped_files`, status `partial`. Every entry under `files` has the partition it was read from. A row of an older file list without a partition number (`-1`), read by path from an image, is read from the partition that is opened for it (chosen automatically) and recorded with that partition; a note in `manifest.json` gives the file list's value. Each partition is read on its own, so the same cache file on two partitions is copied twice, once with each partition. Every cache file is copied, also one whose content is the same as that of another file on the same partition (for example the same URL in two profiles): each has its own entry with its own path, inode and partition, with and without `icat`. Cache files that fail to copy also make the run end with `partial` (`Failed to copy N cache file(s); their entries under files give the error`); no empty or partly written copy of them is left in the run folder. `icat` is used only for E01/Ex01 images: directory evidence is always read file by file from the folder, even when its file list has inodes. See Workflow and Behavior → Partitions.
- Record of the `icat` calls: `icat` runs once per cache file. A run that uses `icat` (`extraction_mode` `icat`) gets one `process_log` row (task `icat`, extractor name `cache_firefox:icat`, so it never counts as a run of the extractor itself). The row has the command with the `icat` path and the image (`<icat> [-o <offset>] <image> <inode>`), the run id, the run folder (`log_file_path`), exit code 0 when every call exited 0 (otherwise 1; a timeout or a call that could not be started counts as failed), the number of files copied (`records_extracted`), the failed calls in `stderr` (one line each, in the order of partition and inode, at most 50), and in `warnings_json` the `icat` path and version, the image, the command template, the number of calls, failed calls, timed-out calls and files copied, the run status and the manifest file. The row is written for every outcome, also for a cancelled run or an error. `manifest.json` (or `manifest.partial.json`) has an `icat` block: `path`, `version`, `image`, `command_template`, `calls`, `failed_calls`, `timed_out_calls`, `copied` and `process_log_id` (the id of the row). The entry of every file `icat` was run on has an `icat` record: `command` (the exact argument list), `offset_sectors`, `exit_code` (null for a timeout or a call that could not be started) and, when `icat` wrote any, `stderr` (from up to 4096 bytes, `stderr_truncated` when cut), and `timed_out` for a timeout. The entry's `error` keeps the first 200 characters, as before. The record is also in the `icat` key of `metadata_json` of the file's `extracted_files` row. A file that `icat` copied but that could not be recorded (for example its hash failed) is removed from the run folder; its entry has the error and the record of the call. If the row cannot be written, the run log and the manifest notes say so; the manifest still has the record of every call, and the run status does not change. A file that could not be copied is stored in `extracted_files` with status `error` (with any strategy).
- Deleted cache files: cache files that the file list marks as deleted are recovered with SleuthKit `icat`, which reads a file by its record (on NTFS, the MFT record). This works only for E01/Ex01 images when `icat` is available. A deleted file is read when the file list gives it an inode other than `0` and a size other than 0, and when no cache file that is not deleted has the same partition and inode. Every other deleted file is listed in `manifest.json` under `skipped_deleted`, with its path, partition, inode and the reason:
  - no inode (with or without `icat`);
  - size 0: The Sleuth Kit had no metadata for the name any more. On NTFS it drops the metadata of a deleted name whose sequence number no longer matches its MFT record, that is, the record was reused;
  - the record belongs to a cache file that is not deleted, for example a name left behind by a rename;
  - `icat` cannot be used for the run (for a deleted file with an inode).

  These rows do not change the status, and neither does an `icat` call that fails on a deleted file (its entry under `files` has the error and the `icat` record, and a note gives the count). Only when `icat` cannot be used and a deleted file has an inode does the run end `partial`, because that file could have been read. The entry of a recovered file has `"deleted": true`. It also has `"realloc": true` when `fls` marked the name `(deleted-realloc)`, which means its record is allocated again. `icat` reads what a record holds now, so a reused record can hold another file. Firefox names an entry file after the SHA1 of its key, and the key is stored in the file. The copy of a recovered file is therefore checked against its name, and the entry's `content_check` gives the result:
  - `match`: the SHA1 of the key is the name. This covers the key at the end of the file only: the body can lie in clusters that another file reuses, so a recovered copy also has `"body_verified": false`;
  - `mismatch`: the file is a cache entry of another key;
  - `not_a_cache_entry`: the file is no cache entry;
  - `not_checked`: the name is no entry hash, as for `index`, `index.log` and doomed files.

  The same keys are in `metadata_json` of the file's `extracted_files` row. `manifest.json` has a `deleted_files` block with the counts (`discovered`, `skipped`, `partition_skipped`, `copied`, `failed`, `content_check`). A deleted file that would be read but is on a partition that is skipped (offset not known, partition cannot be read) is listed under `skipped_files` with the other files of that partition and makes the run `partial` as they do; `partition_skipped` counts such files. The `realloc` mark needs a file list generated with this version; in an older file list every deleted row counts as not marked.
- Ingestion (transform + store): CacheIngestionHandler parses cache2 entries (URL, headers, metadata), inserts urls via insert_urls, registers browser_inventory, and carves images from response bodies (gzip/brotli/zstd/deflate) via insert_image_with_discovery; can compute deferred hashes. Rows from a recovered deleted file have the note `Recovered from a deleted cache file (body not verified)` (`urls.notes`; in `browser_inventory.extraction_notes` before the URL). No image is carved from a recovered file, because its body is not verified; the run log gives the count. Nothing is ingested from a recovered file with `content_check` `mismatch` or `not_a_cache_entry`, or with `realloc` and a `content_check` other than `match`: the copy and its entry stay in the run folder, and the run log gives the count. A recovered `index` or `index.log` is not parsed into `firefox_cache_index`: its rows would have the run, partition and path of the live index (often it is the old index that Firefox replaced), and the table has no column to mark them. Its copy, manifest entry and `extracted_files` row stay, and the run log gives the count. A recovered entry file does not count as the entry file of an index row (`has_entry_file`, `entry_source`); its URL is still shown when no entry file that is not deleted has the name.
- Outputs: Run-id subdirectory with extracted cache files, manifest.json (and part files), carved_images/ output, extracted_files audit records, urls/images/inventory entries.
- Special behavior: Hash mode selectable (extraction/ingestion/disabled) and skips supporting files (index/doomed/trash) during ingestion.
- Notes: Optional brotli/zstandard dependencies; alias FirefoxCacheExtractor for backward compatibility.

### FirefoxAutofillExtractor
- Purpose: Extract form history and saved credentials from Firefox-based profiles.
- Extraction (source): formhistory.sqlite, logins.json, key4.db/key3.db, and signons.sqlite via firefox/_patterns ("autofill"); files copied to output_dir.
- Ingestion (transform + store): Parses moz_formhistory and moz_deleted_formhistory, logins.json, and legacy moz_logins in signons.sqlite; converts PRTime/epoch timestamps; inserts via insert_autofill_entries, insert_credentials, and insert_deleted_form_history_entries (clears prior run data).
- Outputs: Copied files + manifest.json + extracted_files audit records; autofill/credentials/deleted_form_history rows.
- Special behavior: Stores encrypted credentials as-is (no decryption); includes NSS key DBs for optional offline decryption.
- Notes: Firefox has no autofill profiles/credit cards; supports Firefox/ESR/Tor.

### FirefoxPermissionsExtractor
- Purpose: Extract site permissions and site-specific preferences.
- Extraction (source): permissions.sqlite and content-prefs.sqlite via firefox/_patterns ("permissions"); files copied to output_dir.
- Ingestion (transform + store): Parses moz_perms with schema detection (origin vs host), normalizes permission types/values, converts PRTime timestamps; parses content-prefs groups/settings/prefs; inserts via insert_permissions and insert_browser_inventory (clears prior run data).
- Outputs: Copied DBs + manifest.json + extracted_files audit records; site_permissions rows.
- Special behavior: Maps permission types via FIREFOX_PERMISSION_TYPE_MAP and supports legacy permission schema.
- Notes: Browser selection via BrowserConfigWidget; supports Firefox/ESR/Tor.

### FirefoxFaviconsExtractor
- Purpose: Extract favicon icons and page-to-icon mappings.
- Extraction (source): favicons.sqlite via firefox/_patterns ("favicons") with journal/WAL/SHM companions; copied to output_dir.
- Ingestion (transform + store): Parses moz_icons/moz_pages_w_icons/moz_icons_to_pages and legacy moz_favicons; hashes and deduplicates icons within one source database and run (browser, path, partition and run, #131); inserts via insert_favicon_with_status and insert_favicon_mappings (a deduplicated icon is counted once, #116); ingesting a run again replaces only that run's favicons and mappings; cross-posts icon/page URLs to urls; inserts large icons (>=64px) to images with pHash.
- Outputs: Copied DBs + manifest.json + extracted_files audit records; favicon image files under output_dir/favicons/ and thumbnails/; urls/images entries.
- Special behavior: Skips icons >1MB; ignores fixed_icon_url_hash; legacy schema support for Firefox <55.
- Notes: Image insertion uses compute_phash; favicon files saved by SHA256-based pathing.

### FirefoxExtensionsExtractor
- Purpose: Extract extension inventory with risk classification.
- Extraction (source): extensions.json and addons.json via firefox/_patterns ("extensions"); copied to output_dir for ELT workflow.
- Ingestion (transform + store): Parses addons.json (supplementary AMO metadata) and extensions.json (primary list), merges by extension ID, computes permission risk via calculate_risk_level and matches known extensions, inserts via insert_extensions (clears prior run data).
- Outputs: Copied JSON files + manifest.json + extracted_files audit records; browser_extensions rows.
- Special behavior: Skips system/builtin addons, tracks signing state, and adds risk factors for high/critical permissions.
- Notes: Uses known_extensions reference list; supports Firefox/ESR/Tor.

### FirefoxSyncDataExtractor
- Purpose: Extract Firefox Sync account and device metadata.
- Extraction (source): signedInUser.json via firefox/_patterns ("sync_data"); copied to output_dir with preview counts.
- Ingestion (transform + store): Parses accountData (email/uid/displayName/verified/profilePath/device), derives synced_types, inserts into sync_data and synced_devices tables, and registers browser_inventory. Ingesting a run again replaces its rows (with its schema warnings) in one transaction: if writing fails, nothing is written, the rows of the earlier ingestion stay and the run ends with error; a cancelled ingestion writes nothing and ends with cancelled. Such an ingestion reports 0 records; Audit → Statistics adds the counts of all ingestions of a run. Values the database cannot store as they are (invalid characters, numbers too large) are stored as text.
- Outputs: Copied JSON + manifest.json + extracted_files audit records; sync_data/synced_devices rows; browser_inventory entries.
- Special behavior: include_raw config controls raw_data JSON storage; handles missing accountData (logged out) gracefully. An unexpected error while the files of the file list are prepared ends the extraction with error.
- Notes: last_sync_time not available in signedInUser.json.

### FirefoxConfigExtractor
- Purpose: Extract investigator-useful Firefox preference settings from profile preference files.
- Extraction (source): `prefs.js` and `user.js` via firefox/_patterns ("config") for Firefox, Firefox ESR, and Tor Browser paths; copied with collision-safe naming and provenance.
- Ingestion (transform + store): Parses restricted `user_pref(...)` syntax (no JS execution), applies a curated allowlist, inserts records into `browser_config` via helper APIs, and registers browser_inventory rows (clears current run only).
- Outputs: Copied config files + manifest.json + extracted_files audit records; browser_inventory entries; `browser_config` rows.
- Special behavior: Stores `config_type=prefs_js` and `config_type=user_js`; preserves duplicate keys using `value_count`; preserves both sources when keys overlap and annotates startup override behavior; records extraction warnings for malformed/unsupported statements.
- Notes: Designed for deterministic, source-distinct ingestion rather than full raw preference dumping.

### FirefoxTransportSecurityExtractor
- Purpose: Extract HSTS entries with cleartext domains.
- Extraction (source): SiteSecurityServiceState.txt, found through the file list on all partitions with the path patterns of firefox/_patterns ("transport_security"); each file is read from its own partition and copied to output_dir with hashes. The filesystem is not scanned.
- Ingestion (transform + store): Parses tab-separated entries, converts last_access (days since epoch) and expiry_ms, inserts URLs via insert_urls and HSTS entries via insert_hsts_entries (cleartext decoded_host), and registers browser_inventory (clears prior run data).
- Outputs: Copied text files + manifest.json + extracted_files audit records; urls and hsts_entries rows; browser_inventory entries.
- Special behavior: Uses last_access as last_seen for URL records and stores cleartext domains (`hashed_host` is Firefox's key with a `firefox_cleartext:` marker, see below). Requires a file list: without one the run stops with an error that asks for the File List extractor; such a run, like a cancelled one, is not reused, so the next run extracts again. Files on a partition that cannot be opened are skipped with a note in the manifest and the evidence log (status `partial`, listed under `skipped_files`); they are never read from another partition. File list rows without a partition number are looked up on the open partition only and recorded with that partition (`listed_partition_index` in the manifest keeps the file list's value). Files larger than 16 MiB are not copied (status `partial` with a note). State values follow Firefox's `SecurityPropertyState` (0 unset, 1 force-https, 2 knockout, 3 negative). `hsts_entries` has one row per distinct host, entry type (`HSTS`; older Firefox versions also `HPKP`, stored in `entry_type`), file path and partition: the same path on two partitions, or an `HSTS` and an `HPKP` line for one host, give separate rows. Rows ingested before this column existed have `entry_type` NULL; a later run replaces such a row for the same host, file path and partition, as it replaces the rows of an earlier run. A host and type repeated within one file keep the first line, as Firefox does when it reads the file; each further line is not stored in `hsts_entries` and is recorded as an extraction warning (`duplicate_entry`) with its values. The counts in the ingestion result, `records_parsed` of the browser inventory and the statistics are the rows written. A key can carry a Firefox origin-attribute suffix between the host and the type (for example `tracker.example^partitionKey=%28https%2Cnews.example%29:HSTS`, or `^firstPartyDomain=…` with first-party isolation); it is split from the host at the last `^`, as Firefox does. `decoded_host` and the URL (`https://tracker.example/`) hold the host without the suffix; the suffix is kept, as written and decoded, in the notes of the HSTS row (`origin_attributes=…`) and of the URL (`origin attributes: …`), and the site of a partition key gets no URL row. Each line gives its own URL row, so the same host with several suffixes gives several URL rows that differ in their notes. `hashed_host` holds Firefox's key without the type (`firefox_cleartext:<host><suffix>`), so each host, suffix and entry type is its own row, with its own expiry and state; only a line that repeats host, suffix and type is a `duplicate_entry` warning. A line with a suffix but an empty host is not ingested and is recorded as a `format_error` warning (`empty_host`).
- Notes: Supports Firefox/ESR/Tor; high forensic value due to cleartext hosts.

### FirefoxSessionsExtractor
- Purpose: Extract session windows/tabs, navigation history, and closed tabs.
- Extraction (source): sessionstore.jsonlz4 and sessionstore-backups/*.jsonlz4/*.baklz4 plus legacy sessionstore.js via firefox/_patterns ("sessions"); copied to output_dir.
- Ingestion (transform + store): Decompresses mozLz4 or parses legacy JSON, builds window/tab records and per-tab navigation history, captures closed tabs, inserts via insert_session_windows/insert_session_tabs/insert_session_tab_history/insert_closed_tabs, and cross-posts URLs to urls.
- Outputs: Copied session files + manifest.json + extracted_files audit records; session tables and urls entries.
- Special behavior: Requires lz4 for jsonlz4; handles legacy sessionstore.js prefix stripping; resolves tab_id for history via window_id/tab_index.
- Notes: Supports Firefox/ESR/Tor.

### FirefoxBrowserStorageExtractor (FirefoxStorageExtractor alias)
- Purpose: Extract Local Storage and IndexedDB content with optional value analysis.
- Extraction (source): webappsstore.sqlite, storage/default/*/ls/data.sqlite, and storage/default/*/idb/*.sqlite via firefox/_patterns ("local_storage"/"indexeddb"); copied with per-origin metadata into manifest.
- Ingestion (transform + store): Parses legacy/modern LocalStorage and IndexedDB metadata/entries, inserts via insert_local_storages and insert_indexeddb_database/insert_indexeddb_entries, and analyzes values with StorageValueAnalyzer to insert urls/emails/storage_tokens/storage_identifiers (clears prior run data).
- Outputs: Copied storage files + manifest.json + extracted_files audit records; local_storage/indexeddb rows; urls/emails/tokens/identifiers rows when analysis enabled.
- Special behavior: Optional Snappy decompression for modern LocalStorage; analysis is configurable (urls/emails/tokens/identifiers) with excerpt sizing.
- Notes: Alias FirefoxBrowserStorageExtractor for backward compatibility.

### FirefoxTorStateExtractor
- Purpose: Collect Tor Browser state/config files for forensic review.
- Extraction (source): TorBrowser/Data/Tor artifacts (torrc, state, cached-*, control_auth_cookie, geoip, pt_state/*, keys/*) via TOR_DATA_ROOTS/TOR_ARTIFACT_PATHS; copied to output_dir.
- Ingestion (transform + store): Registers each file in browser_inventory; parses torrc directives and inserts them into browser_config via insert_browser_configs; stores parsed summary in inventory notes; other files are inventory-only.
- Outputs: Copied files + manifest.json + extracted_files audit records; browser_inventory entries with extraction_notes/notes; browser_config rows for torrc directives.
- Special behavior: File_type classification (torrc/state/cached/pt_state/keys/etc.) drives ingestion notes.
- Notes: Tor-only (SUPPORTED_BROWSERS = ["tor"]).

## Patterns
- File/path patterns: FIREFOX_BROWSERS defines profile_roots/cache_roots for firefox/firefox_esr/tor, and FIREFOX_ARTIFACTS lists relative paths for places.sqlite, cookies.sqlite, formhistory.sqlite/logins.json/key*.db, sessionstore*.jsonlz4, permissions.sqlite/content-prefs.sqlite, favicons.sqlite, extensions.json/addons.json, signedInUser.json, SiteSecurityServiceState.txt, prefs.js/user.js, cache2/entries/*, and storage/default paths.
- Tor Browser locations: the bundle layout `…/TorBrowser/Data/Browser/<profile>` below `Tor Browser` (Windows: Desktop, Downloads, AppData/Local or any folder), `Tor Browser.app/Contents/Resources` (macOS) and `tor-browser*` / `.tor-browser` (Linux); and for macOS the data folder outside the application, `Users/<user>/Library/Application Support/TorBrowser-Data/Browser/<profile>` (application in `/Applications`) or `TorBrowser-Data/Browser/<profile>` next to the application. The Tor files (**Tor State**) are in `Data/Tor` and `TorBrowser-Data/Tor` at the same places.
- Browser label (`detect_browser_from_path`, `is_tor_browser_path`): a file is labelled `tor` (case ignored) when its path has the layout of Tor Browser, wherever it is: the folders `TorBrowser/Data/Browser` or `TorBrowser/Data/Tor` in a row, or `TorBrowser-Data/Browser` or `TorBrowser-Data/Tor`. Without that layout it is labelled `tor` when one folder of its path is named `Tor Browser`, `Tor Browser.app`, `TorBrowser`, `TorBrowser.app`, `TorBrowser-Data` or `.tor-browser`, or starts with `tor-browser`, `TorBrowser_` (old macOS bundles) or `org.torproject.torbrowser` (Android). For this second rule, two kinds of folders are not looked at: the folder of the user (below `Users`, `home` or `Documents and Settings`), so a user named `mentor-browser` or `tor-browser` keeps the label `firefox` for a Firefox profile; and everything from a Firefox profiles folder on (`Mozilla/Firefox`, `.mozilla/firefox`, `Firefox/Profiles`), so a file or folder inside a Firefox profile cannot change the label. A part of a longer folder name does not count. `firefox_esr` is given for a profile folder below `Profiles` or `.mozilla/firefox` with `-esr` in its name, or a path with `Firefox ESR` in it; everything else is `firefox`. A file of a browser that is not selected is left out of the run, without a line in the run log. The file list patterns that History, Cookies, Bookmarks, Autofill, Extensions and Session Restore write themselves do not cover a bundle whose folder is named `TorBrowser` instead of `Tor Browser` (`TorBrowser/Browser/TorBrowser/Data/Browser`). Firefox Cache searches for `cache2` folders and gives no browser label.
