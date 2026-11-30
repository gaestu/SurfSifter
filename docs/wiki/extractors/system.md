# System

Source: `src/extractors/system/`

## Overview
- Scope: Windows and macOS system artifacts — registry hives, Jump Lists, file system enumeration, DPAPI credential decryption, and macOS property list parsing.
- Extraction: Copy system artifact files (hives, Jump Lists, plists, DPAPI key material) into case output with manifests.
- Ingestion: Analyze hives with rules into `os_indicators`; parse Jump Lists/LNKs into `jump_list_entries` and `urls`; enumerate file systems into `file_list`; decrypt DPAPI-protected browser secrets; parse macOS plists into `os_indicators`.

## Extractors
### SystemRegistryExtractor
- Purpose: Extract Windows registry indicators for forensic analysis (e.g., system info, startup, network profiles).
- Extraction (source): Offline registry hives discovered via glob patterns in evidence (SYSTEM, SOFTWARE, SAM, SECURITY, NTUSER.DAT, UsrClass.dat).
- Ingestion (transform + store): Applies registry rule targets to exported hives; normalizes findings and inserts into `os_indicators`.
- Outputs: `manifest.json` plus copied hive files under `hives/`; ingestion summary `ingestion_registry.json`.
- Dependencies: `regipy` required for ingestion; extraction does not require it.
- Notes: Uses rule set loaded from `rules.py` via `load_registry_rules`; supports purge-by-evidence and run_id cleanup.

### SystemJumpListsExtractor
- Purpose: Extract Jump List and Recent Item artifacts, including browser URLs and file targets.
- Extraction (source): Jump List and Recent Item files from user profile paths (AutomaticDestinations, CustomDestinations, standalone `.lnk`).
- Ingestion (transform + store): Parses OLE/Custom Jump Lists and LNKs, derives titles/URLs, inserts into `jump_list_entries` and `urls`.
- Outputs: `manifest.json` plus copied Jump List/LNK files in the extractor output directory.
- Dependencies: Requires `olefile` for extraction and ingestion; uses AppID registry to classify browser Jump Lists.
- Notes: Clears prior Jump List entries and related URLs for the evidence before ingestion to avoid duplicates.

### SystemFileListExtractor
- Purpose: Enumerate the file system entries of an E01 image with SleuthKit. The file list is what most browser extractors use to find files on all partitions.
- Extraction (source): Full file listings of every partition of the image that `fls` can read, generated with SleuthKit `fls`.
- Extraction (behavior): Detects the partitions of the image with pytsk3, the library SurfSifter also uses to open a partition, then runs `fls` on every partition and writes the entries directly to the `file_list` table with columns for filename, path, size, timestamps (modified/accessed/changed/created), inode, partition index, and deleted flag. `mmls` is not used.
- Ingestion: None. The extraction writes to the database; File List has no **Ingest Results** step and no configuration options.
- Outputs: `file_list` table entries; `manifest.json` with the outcome (`status`: `ok`, `error` or `cancelled`, and `error`), the `fls` that ran (`tools.fls`: path and version), how the partitions were detected (`partition_detection`), one record per partition (`partitions`), the number of entries added per partition (`partition_stats`) and the `fls` errors (`fls_errors`). A run that stops before `fls` is started (missing `fls`, directory evidence, no database connection) writes no `manifest.json` and changes nothing in the file list; the file of an earlier run stays. `record_count` is the number of entries the run added.
- Dependencies: SleuthKit `fls` is **required**, resolved via bundled binaries or system PATH (see Install). Without `fls` the run fails with "SleuthKit (fls) is required", and adding an E01 image shows a warning that no file list was generated. The File List row in the Extraction tab shows whether `fls` was found. The path and version of the `fls` that ran are in the run log (`Using fls: ...`) and in `manifest.json`; the version can differ from the version of The Sleuth Kit inside pytsk3, which is recorded under `partition_detection`.
- Notes: The file_list table is a prerequisite for multi-partition discovery in many browser extractors.
- Partitions: every row has the number of the partition it was listed from, and extractors open that partition to read the file. The numbers come from the pytsk3 detection, which is also what opens a partition, so a row and the partition it is read from agree. `fls` is run on every detected partition, also on one on which SurfSifter could not open a file system (for example a reserved or an encrypted partition). A partition without entries in the file list is named in the run log (`Partition N (...) has no entries in the file list: ...`) and in `manifest.json` (`partitions`: `listed` is `false`, `reason` says why: the `fls` exit code and error text, or that `fls` ran without error and reported no entries). Extractors that need the file list find nothing on such a partition. Each failed `fls` pass also gives a warning in the run log (`fls warning: partition N (pass) exit code X: error text`) and an entry under `fls_errors`. The run fails when no partition has entries after the run and `fls` ended with an error on at least one of them ("No partition of the image could be listed"). When another partition has entries, a run with `fls` errors still ends with `success`; so does a run on an image on which `fls` reports no entries without any error. In `partitions`, `entries` is the number of rows the file list has for the partition after the run and `entries_added` the number this run added: a repeated run adds no rows for entries that are already there. `completed` is `false` for a partition that was not listed to the end because the run was cancelled or stopped with an error (for example a database error); such a partition can have entries, and it is named in the run log (`Partition N (...) is not listed completely (...)`) and has a `reason`. In the run log, partition names and `fls` error texts are written with escapes for control characters, `<`, `>`, `&` and `\` (for example `\x3c` for `<`), because they come from the image; `manifest.json` has them unchanged.
- Automatic generation: when an E01 image is added, File List runs automatically (setting `extraction.auto_generate_file_list` in `config.yml`, on by default). It is the same run as from the Extraction tab and leaves the same records: a `process_log` row (`extract:file_list`), the evidence log, a statistics run and `manifest.json`. A progress dialog with **Cancel** is shown. When the generation fails, a dialog says so and gives the error; run **File List** from the Extraction tab to try again. After **Cancel** there is no dialog; the entries written up to then stay in the file list, and `manifest.json` (`status`: `cancelled`) says which partitions were not listed completely, so run **File List** to complete it. The evidence log has a line that the run was started automatically, and a line when it was not started (with the reason, for example a missing `fls`) or was cancelled.
- Directory evidence: no file list is available. `fls` reads a disk image, not a folder. File List cannot run there ("No file list is available for directory evidence"); a batch run lists it as skipped. Extractors that need the file list find nothing on directory evidence, the others search the folder.
- Hashes: `fls` computes no hashes, so a generated file list has no MD5, SHA-1 or SHA-256 values. **Match Against Reference Lists** in the File List tab compares file names only.
- CSV import (removed): earlier versions could import a file list from a CSV (FTK, EnCase, generic). The import was removed because an imported list describes what the other tool saw, not what SurfSifter opens. Rows imported before stay in the case and are used as before; no row is deleted or converted. On directory evidence, such a row is read from the evidence folder when it has no partition number and skipped when it has one (see Workflow and Behavior → Partitions). The copy of the imported CSV in the File List output folder of an old case (`file_list.csv`) is no longer read. As before this change, a batch run that includes File List (Run All, case-wide run) replaces the output folder and with it this copy; a single run of File List leaves it. The rows in the case do not depend on it. Copy the file elsewhere first if it must be kept.

### SystemDpapiDecryptExtractor
- Purpose: Decrypt Windows DPAPI-protected browser secrets (passwords, cookies, credit cards) offline.
- Extraction (source): Windows registry hives (SYSTEM, SAM, SECURITY) for key material, DPAPI master keys from Users/*/AppData/Roaming/Microsoft/Protect/<SID>/<GUID>, and Chromium Local State files from all supported browsers (Chrome, Edge, Brave, Opera, Vivaldi).
- Extraction (behavior): Copies hives (or reuses from registry extractor), master key files, and Local State JSON into case output with manifest.
- Ingestion (transform + store): Full decryption pipeline — (1) extract boot key from SYSTEM hive, (2) extract NTLM hashes from SAM, (3) attempt master key decryption via password/NTLM hash/empty password/DPAPI_SYSTEM keys, (4) unwrap Chromium v10 AES keys from Local State, (5) batch decrypt v10-encrypted blobs; inserts into `windows_users`, `dpapi_master_keys`, `chromium_app_keys`; updates existing `credentials`, `cookies`, `credit_cards` with decrypted values; writes `decrypt_audit` trail.
- Outputs: Copied hives and key files; decrypted credential/cookie/credit card values; full decrypt_audit trail.
- Dependencies: `regipy` required for registry hive parsing; Windows SYSTEM/SAM/SECURITY hives must be extractable.
- Notes: Two-phase workflow — extraction collects raw files, ingestion performs CPU-intensive cryptography; config options (auto_sam, user_password, decrypt flags) control decryption attempts; all attempts logged in decrypt_audit; supports multi-user evidence with fallback key matching.

### SystemMacosPlistExtractor
- Purpose: Extract macOS system artifacts from property list (plist) files — system configuration, installed applications, user activity, and quarantine events.
- Extraction (source): 15 plist patterns: SystemVersion.plist, SystemProfiler preferences, NetworkConfiguration, GlobalPreferences, Application Info.plists, package receipts, LaunchServices, RecentItems, Finder preferences, Spotlight preferences, QuarantineEventsV2, and default browser preferences.
- Extraction (behavior): Scans evidence for matching plist files (binary and XML); copies to case workspace preserving directory structure relative to evidence root.
- Ingestion (transform + store): Parses plists into typed `os_indicators` — OS version, hardware info, timezone/locale, installed applications, package install receipts, URL scheme handlers, recent documents/servers, Finder sidebar entries, Spotlight search history, quarantine events (downloaded files with referrer URLs), and default browser; all indicators stored with provenance="macos_plist" and detailed extra_json metadata.
- Outputs: Copied plist files; os_indicators entries with 12+ indicator types.
- Dependencies: Python stdlib `plistlib` (always available); QuarantineEventsV2 is SQLite (special case parsed inline).
- Notes: Quarantine events are high-value forensic data showing downloaded files with timestamps and referrer URLs; Spotlight metadata reveals search history; provenance tracking links all indicators to source files.

## Patterns
- File/path patterns: Registry hive globs under `Windows/System32/config/*`, `Users/*/NTUSER.DAT`, `Users/*/.../UsrClass.dat`, and legacy `Documents and Settings` paths; Jump Lists under `Users/*/AppData/Roaming/Microsoft/Windows/Recent/{AutomaticDestinations,CustomDestinations}` and `Recent/*.lnk`; DPAPI master keys under `Users/*/AppData/Roaming/Microsoft/Protect/<SID>/<GUID>`; Chromium Local State in browser User Data directories; macOS plists under `/Library/`, `Users/*/Library/Preferences/`, and `System/Library/CoreServices/`.
- Registry/OS patterns: Rule targets include key paths such as `Microsoft\\Windows NT\\CurrentVersion`, `...\\Run/RunOnce`, `...\\NetworkList\\Profiles`, and `ControlSet001\\...` in SYSTEM/SOFTWARE hives.
- Notes: Patterns are case-insensitive via explicit glob variants in registry hive scanning; macOS plist discovery uses both absolute and relative path forms for multi-partition support.
