# IE Legacy Family

Source: `src/extractors/browser/ie_legacy/`

## Overview
- Scope: Internet Explorer 10/11 and Legacy Edge (EdgeHTML/UWP) artifacts, including WebCache ESE, container.dat, favorites, cookies, typed URLs, DOMStore, recovery, and reading list.
- Extraction: Uses ie_legacy/_patterns globs and targeted file_list discovery to copy WebCacheV01.dat plus ESE logs and file-based artifacts into per-extractor output dirs with manifests. The filesystem is not searched: without a file list a run stops with "File list required" (see Workflow and Behavior → Partitions).
- Deleted files: Classic History (by default), Tab Recovery, DOM Storage and INetCookies (when deleted files are included) read one row per path. The file list can have a live file and deleted entries with the same path (see System → File List). A deleted row is read by its path, and by path they all give the live file. Of the rows of one path these extractors read the live one, by its metadata address where that is possible (see Workflow and Behavior → Partitions). When the path has no live file they read one of its deleted entries: which entry a read by path gives is up to SleuthKit. A deleted entry they leave out that has data of its own (a metadata address other than 0, a size other than 0, and not the record of the file that was read) is named in the run log and in the `notes` of `manifest.json` with its partition and metadata address (`Deleted file not read: ...`, or `Deleted entry not read separately: ...` when the path has no live file, with the reason), and the run ends `partial`. Other entries left out get no note: there was nothing else to read.
- Ingestion: Parses ESE databases, registry hives, and file-based formats (INI, cookie text, XML/JSON, binary recovery) and inserts into browser_history, downloads, cookies, bookmarks, local_storage, and urls tables.
- Dirty state: an ESE database that was not shut down cleanly (`WebCacheV01.dat`, `container.dat`) and an `NTUSER.DAT` in a dirty state are read as the file itself is; their logs are not applied. The state is in `manifest.json` (`transaction_state`), and a dirty file gets a warning at the extraction and at every ingestion that reads it (IE History, IE Cookies, IE Downloads, IE Cache Metadata, IE DOM Storage, IE Typed URLs, Edge Legacy Container), with a row in Audit → Warnings. What was changed last can be missing or have its earlier content, and what was deleted last can still be shown. No run ends `partial` for it (see Extraction → Registry hives and ESE databases in a dirty state).
- Files read in part (see Extraction → What an ingestion does with the earlier rows, "A file that is read in part"): IE History, IE Cookies, IE Downloads and IE Cache Metadata name the container, for example `IE History <path> (copy <copy>): Container_5 (History): 2 record(s) not read, the first: …`.
  - A record that cannot be read, or whose `Url` cannot, is left out. A record with another value that cannot be read is kept without the value, and counted as `value(s) of kept records`. A visit count that cannot be read is stored as 1.
  - Long values (`Url`, `ResponseHeaders`) lie outside their record. In newer databases they have a key of 8 bytes, which the library (libesedb) cannot read: these values are reported as not read (`unsupport long value key size: 8`). So a WebCache that is not damaged can be `partial` (or `error`, when no record is left), above all in IE Cache Metadata.
  - A database that cannot be opened, or that has no table `Containers`, is an error. So is one of which something could not be read and that gave no record.
  - A container that is listed and has no table is not an error; databases that were closed cleanly have such containers. The run log names it (`The container … has no table: nothing to read`).
  - IE DOM Storage and Edge Legacy Container report the values they cannot read too (`… N value(s) not read …`). A record that cannot be read still ends the reading there, with an error: none of the entries of that database are kept in IE DOM Storage, and the rest of the table is missing in Edge Legacy Container (#233).
  - A Classic History file (`index.dat`) that cannot be read is an error.

## Extractors
### IEWebCacheExtractor
- Purpose: Copy IE/Edge WebCacheV01.dat ESE databases and required log/journal files.
- Extraction (source): WebCacheV01.dat matches from ie_legacy/_patterns ("webcache") plus the log and journal files that the file list has in the folder of the database and on its partition (V01.log, V01.chk, V01tmp.log, the numbered V01*.log, V01res*.jrs, WebCacheV01.jfm; names compared without regard to case, deleted entries left out; on a folder evidence, rows without a partition number, listed with 0 or -1 or no value, are the one file system). A file that is in the folder but not in the file list is not copied, and no folder is searched.
- Ingestion (transform + store): None; artifact-specific WebCache ingestors handle parsing.
- Outputs: Copied WebCache DBs and log files, manifest.json, and extracted_files audit records. Each copied log and journal file has its own manifest entry (file_type `log`) with size, MD5 and SHA-256, and its path as the file list gives it, in the same form as the path of the database.
- Special behavior: Multi-partition discovery via file_list (filename WebCacheV01.dat, path %WebCache%). Output names carry partition, user and a hash of the database path: the database is `p<partition>_<user>_<hash>_WebCacheV01.dat`, and its log and journal files keep their own name behind the same prefix (`p<partition>_<user>_<hash>_V01.log`), so the files of two WebCache folders of one user name never replace each other.
- Failures: a log or journal file that the file list has and that cannot be read or written gets a manifest entry with `copy_status: error` and the note `Failed to copy <path> (partition <n>): <error>`; the run ends `partial` (unless it is cancelled), and the database and its other files are still copied. The log and journal files of a database that could not be copied are not copied; they are listed under `failed_files` with the reason `the database they belong to could not be copied`, and one note gives their number (`Failed to copy <count> WebCache log or journal file(s) on partition <n>: …`). Those of a database on a partition that cannot be read are listed under `skipped_files` with the reason, and a note of their own gives their number (`Skipped <count> WebCache log or journal file(s) on partition <n>: <reason>`). A database that was copied and has no log or journal files in the file list gets the note `No log or journal files of <path> (partition <n>) are listed in the file list`; this note alone does not change the status `ok`. If the file list query for the log and journal files fails, the run ends with status `error`, as for a failed query for the databases.
- Dirty database: the database state of the header of each copied database is recorded in its manifest entry (`transaction_state`); a database that is not in the state clean shutdown gets a warning in the run log and a note in `manifest.json`. The copied log files are not applied.
- Notes: ESE library checked for status/version only; can_extract=True, can_ingest=False.

### IEHistoryExtractor
- Purpose: Ingest browsing history from WebCache History containers.
- Extraction (source): None; reads WebCache manifest/output from IEWebCacheExtractor.
- Ingestion (transform + store): WebCacheReader parses all "History" containers; URL cleanup for "Visited: user@..." and "user@scheme://"; FILETIME to ISO; inserts browser_history and aggregated urls.
- Outputs: Database rows only (browser_history, urls); no files emitted.
- Special behavior: Accepts any URL scheme; sanitizes title fields that look binary; handles multiple History containers per DB.
- Notes: Requires ESE parsing library; registers browser_inventory and updates ingestion status.

### IECookiesExtractor
- Purpose: Ingest cookie metadata from WebCache cookie containers (URL references only).
- Extraction (source): None; reads WebCache manifest/output from IEWebCacheExtractor.
- Ingestion (transform + store): Parses containers with "cookie" in name; FILETIME to ISO; flags to secure/httponly; inserts cookies with empty value and note "webcache_metadata:url_reference_only".
- Outputs: Cookies table rows only; no files emitted.
- Special behavior: Cookie name derived from URL (Cookie:user@domain/path) for uniqueness.
- Notes: Requires ESE parsing library; actual cookie values come from IEINetCookiesExtractor, for systems before Windows 10 version 1709 (see there).

### IEDownloadsExtractor
- Purpose: Ingest download history from WebCache iedownload container.
- Extraction (source): None; reads WebCache manifest/output from IEWebCacheExtractor.
- Ingestion (transform + store): Parses iedownload container; http/https only; filename from field or URL; Content-Length/MIME from ResponseHeaders; inserts browser_downloads and urls.
- Outputs: Database rows only (browser_downloads, urls); no files emitted.
- Special behavior: start_time uses ModifiedTime, end_time uses AccessedTime; state marked complete when AccessedTime present.
- Notes: Requires ESE parsing library; registers browser_inventory and updates ingestion status.

### IECacheMetadataExtractor
- Purpose: Ingest cache URL metadata from WebCache Content containers.
- Extraction (source): None; reads WebCache manifest/output from IEWebCacheExtractor.
- Ingestion (transform + store): Parses Content*/cache containers; extracts URL, timestamps, FileSize, and ResponseHeaders content-type; inserts urls with notes (protected_mode/size/dir/type).
- Outputs: urls rows only (cache metadata); no cache files extracted.
- Special behavior: Marks "protected_mode" when container name includes "low".
- Notes: Requires ESE parsing library; does not extract cached file content.

### IEDOMStorageExtractor
- Purpose: Extract and ingest DOM Storage from IE WebCache DOMStore and from the DOMStore files of IE and Edge Legacy.
- Extraction (source): DOMStore files via ie_legacy/_patterns ("dom_storage"); copied per partition/user into ie_dom_storage output.
- Ingestion (transform + store): Parses extracted DOMStore files (XML or key=value) into local_storage; also parses WebCache DOMStore containers from ie_webcache manifest when ESE available.
- Outputs: Copied DOMStore files, manifest.json, extracted_files audit; local_storage rows.
- Special behavior: Skips WebCache DOMStore when ESE missing; WebCache values decoded from Data bytes or hex fallback. The address of a WebCache entry has the form `DOMStore:http://host/`: it is stored as the key, and `http://host` as the origin. The entries of a DOMStore file do not name their website, so they have no origin. The browser is that of the path of the file or database (Internet Explorer, also of a system profile or in `Windows.old`, or Legacy Edge).
- Before #273, the origin of every WebCache entry was `domstore://`, and the browser was always `ie` for a WebCache entry and `edge_legacy` for an entry of a DOMStore file. A case ingested before gets the right values when the results of IE DOM Storage are ingested again.
- Notes: Depends on IEWebCacheExtractor output for IE DOMStore; ESE optional.

### IEINetCookiesExtractor
- Purpose: Extract and ingest file-based cookies (.cookie/.txt) outside WebCache.
- Extraction (source): INetCookies/Cookies patterns from ie_legacy/_patterns ("inetcookies"), including Low integrity paths; copied per partition/user with hashes.
- Ingestion (transform + store): Parses `.cookie` and `.txt` files in the layout of Internet Explorer, nine lines per cookie: name, value, host and path, flags, expiry (two lines), creation (two lines), `*`. Stores name, value, domain, path, expiry, creation time, Secure and HttpOnly. A `.txt` file without such a cookie is read as a Netscape cookie file (tab-separated), which has no creation time and no HttpOnly.
- Outputs: Copied cookie files, manifest.json, extracted_files audit; cookies rows.
- Special behavior: Flags low-integrity via path and stores note. A cookie that is cut off after its host is stored with what is there; its missing times and flags are empty, and so is a path that is cut off. SameSite is empty: the files do not have it. The Cookies table still shows an empty Secure or HttpOnly flag as "No", an empty SameSite value as "unset" and an empty expiry as "Session". In the nine-line layout, a part whose third line is no host and path (host, then a slash) is no cookie.
- Windows 10 since version 1709: cookies are no longer stored in files. The folder holds only `deprecated.cookie` with a sentence that says so, which gives no row. The cookies are in tables `CookieEntryEx_…` of `WebCacheV01.dat`, which SurfSifter does not read yet (#274).
- Before #273, the lines were read in the wrong order: the expiry was missing or wrong, Secure and HttpOnly said nothing about the cookie, the creation time was not stored, SameSite was `None` for every cookie, and `.txt` files of Windows Vista and 7 gave no cookie. A case ingested before gets the right values when the results of IE INetCookies are ingested again (**Ingest Results**); the ingestion reads the copies in the output folder.
- Notes: Complements WebCache cookie metadata; no external tools required.

### IEFavoritesExtractor
- Purpose: Extract bookmarks from IE/Edge Favorites .url files.
- Extraction (source): Favorites .url patterns; non-recursive scan plus targeted recursive walk of Favorites dirs; copies files and records crtime/mtime.
- Ingestion (transform + store): Parses INI-style .url with multi-encoding fallback; inserts bookmarks and cross-posts to urls (skips javascript/data).
- Outputs: Copied .url files, manifest.json, extracted_files audit; bookmarks and urls rows.
- Special behavior: folder_path derived from Favorites subfolders; date_added from original crtime/mtime.
- Notes: Pure Python; no external tools required.

### IETypedURLsExtractor
- Purpose: Extract manually typed URLs from NTUSER.DAT registry hives.
- Extraction (source): NTUSER.DAT files in user profiles; copied per partition/user to ie_typed_urls output.
- Ingestion (transform + store): regipy reads the keys `Software\Microsoft\Internet Explorer\TypedURLs` and `TypedURLsTime` of the hive, each value whole; a URL `urlN` gets the FILETIME of the `TypedURLsTime` value of the same name (`urlN`; a name `urlNTime` is read too) as its first and last seen time; inserts urls with notes.
- Outputs: Copied NTUSER.DAT, manifest.json, extracted_files audit; urls rows.
- Special behavior: A hive without the TypedURLs key gives no row and no error. A URL without a `TypedURLsTime` value is stored without a time: the fallback to the key's last-write time does not find that time in what regipy hands over.
- Before #219, the keys were looked up with a path that regipy reads without its first part (`Software`), so in an NTUSER.DAT no TypedURLs key was found: no typed URL was stored, and the run log had an error for every hive. A time was also only taken from values named `urlNTime`, which Windows does not use, and a URL longer than 256 characters would have been cut. A case ingested before gets the typed URLs when the results of IE Typed URLs are ingested again (**Ingest Results**, or a **Run All** that reuses the output); the ingestion reads the copies of NTUSER.DAT in the output folder.
- Dirty hive: the `.LOG1` and `.LOG2` of the hive are not copied and not applied; a URL typed shortly before the image was taken can be only there. The state of the hive is in its manifest entry (`transaction_state`), and a dirty hive gets a warning at the extraction and at the ingestion.
- Notes: Requires regipy; registers browser_inventory and updates ingestion status.

### IETabRecoveryExtractor
- Purpose: Extract session recovery .dat files and recover open-tab URLs.
- Extraction (source): IE Recovery/Active, Last Active, Immersive, and Edge Legacy Recovery paths; copies .dat files per partition/user.
- Ingestion (transform + store): Extracts URLs from UTF-16 and ASCII patterns; inserts browser_history rows (tabs) and urls; optional FILETIME heuristic for session time.
- Outputs: Copied recovery .dat, manifest.json, extracted_files audit; history and urls rows.
- Special behavior: recovery_type derived from path (active/last_active/immersive/inprivate); URL validation checks scheme and TLD.
- Notes: Timestamps are heuristic and may be missing.

### LegacyEdgeContainerExtractor
- Purpose: Extract and ingest Legacy Edge UWP container.dat ESE databases.
- Extraction (source): container.dat in Microsoft.MicrosoftEdge_* UWP paths (including Windows.old); skips zero-size files and copies readable files with hashes.
- Ingestion (transform + store): ESEReader parses tables with URL/cookie/storage columns; inserts browser_history, urls, cookies (metadata only), and local_storage; cache containers are skipped.
- Outputs: Copied container.dat files, manifest.json, extracted_files audit; database rows as above.
- Special behavior: container_type inferred from path (history/cookies/cache/domstore); unreadable sparse files marked failed with notes. Files that cannot be read make the run end `partial`, also when no file could be read (before, `error`).
- Dirty database: the log files of a `container.dat` are not copied and not applied. The database state is in the manifest entry of each copy (`transaction_state`), and a database that is not in the state clean shutdown gets a warning at the extraction, and at the ingestion when its container is read (history, cookies, DOM storage; a cache container is copied and not read).
- Notes: Requires ESE parsing library; cookies stored with note "container_dat_metadata:url_reference_only".

### EdgeReadingListExtractor
- Purpose: Extract Legacy Edge Reading List entries as bookmarks.
- Extraction (source): ReadingList and related feeds patterns under Edge UWP paths; copied per partition/user.
- Ingestion (transform + store): Attempts JSON, XML, then plain-text URL extraction; inserts bookmarks (folder_path "Reading List") and cross-posts urls.
- Outputs: Copied Reading List files, manifest.json, extracted_files audit; bookmarks and urls rows.
- Special behavior: Dates are stored in UTC ISO 8601 (`+00:00`). ISO 8601 text is converted to UTC; text without a time zone is taken as UTC. Numbers (also as text) are read as Unix seconds, milliseconds or WebKit microseconds by size. A date that cannot be read is left empty, and its stored text goes to the bookmark's notes (`date_added (unparsed): …`). javascript/data URLs are skipped for the urls table.
- Failures: an entry that cannot be written is named in the run log and counted as failed; the file's Browser Inventory row ends `partial` (or `error` when no entry was written), with the count in its notes. A file that cannot be read ends `error`. A failed write to the urls table is a warning. Each of these makes the run end `partial`.
- Notes: Legacy Edge only; no external tools required.

## Patterns
- File/path patterns: WebCacheV01.dat (+ V01*.log/jrs/jfm), Legacy Edge container.dat, Favorites *.url, INetCookies *.cookie/*.txt, NTUSER.DAT, DOMStore, ReadingList, and Recovery/*.dat in user, system, and Windows.old paths.
- Notes: ie_legacy/_patterns defines per-browser globs and helpers (get_patterns/get_all_patterns) plus detect_browser_from_path for ie/ie_system/ie_old_windows/edge_legacy classification.
