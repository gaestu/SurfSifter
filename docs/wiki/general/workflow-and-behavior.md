# Workflow and Behavior

This page describes the app's general behavior and forensic workflow assumptions.

## Read-only evidence access
- Evidence is opened in **read-only** mode through libewf + pytsk3.
- Source images are never modified.

## Case-based storage
- Each case has its own directory, chosen when you create/open a case.
- All outputs (databases, extracted artifacts, reports, logs) are stored inside the case directory.

## Offline extraction
- Extraction and parsing are performed locally.
- Optional browser preview (when enabled) is sandboxed for safer URL inspection.

## Partitions
- When SurfSifter opens an image, it selects one partition automatically (normally the largest one with a Windows folder).
- The browser extractors, Jump Lists, Registry Reader, DPAPI Decrypt and macOS Plist Reader find their files through the file list, on every partition of the image that the file list covers. There is no option to limit a run to one partition.
- The file list is generated with SleuthKit `fls` from every partition of the image that `fls` can read: automatically when the image is added, or with the **File List** extractor. Both are the same run and leave the same records (`process_log` row, evidence log, `manifest.json`). The partition numbers come from the detection that SurfSifter also uses to open a partition. A partition without entries in the file list is named in the run log and in `manifest.json`, with the reason (see System extractors → File List); extractors that need the file list find nothing there. When the automatic generation fails, a dialog says so. SleuthKit is required for the file list (see Install); without `fls` there is no file list.
- The file list is the only way these extractors find files. They do not search a filesystem in its place:
  - Without a file list for the evidence, the extractor stops with status `error`. The run log and `manifest.json` say "File list required: No file list for this evidence. The extractor finds files through the file list and does not search the filesystem. Run the File List extractor first." The text is the same for every extractor. Nothing is extracted, and the automatically selected partition is not searched instead: such a search would cover one partition only, and the run would look complete. Run **File List**, then run the extractor again. **Run All** runs File List first and extracts a run that ended with this error again (Extraction tab → When output is reused). See Troubleshooting → "File list required".
  - When the file list has no file for an extractor, the extractor finds nothing. It does not search the automatically selected partition instead.
  - Chromium Cache and Chromium Extensions take the partitions from the file list and then search those partitions for their folders. A partition without a matching file list entry is not searched. When a partition opens but the search finds none of the files that the file list gives there, those files are listed under `failed_files` in `manifest.json`, with one note per partition, and the run ends with `partial`.
  - This applies to the Chromium, Firefox, Tor State, Safari and IE / Edge Legacy extractors, and to Jump Lists, Registry Reader, DPAPI Decrypt, macOS Plist Reader and Filesystem Images. Filesystem Images no longer generates a missing file list with `fls` itself.
- If the file list cannot be read because of a database error (for example a locked evidence database, or an evidence database without the `file_list` table), an extractor that uses the file list stops with status `error`; this includes Filesystem Images. The run log and `manifest.json` have the reason: `File list discovery for … failed (database error): …`, followed by the error text of SQLite. Firefox Cache and Filesystem Images, which open the evidence database themselves, also stop this way when they cannot open it or cannot read the case database. Firefox Cache writes it to `manifest.partial.json` of the run and writes no `manifest.json`; a resumed Chromium Cache run has it in the run log only. This is not reported as a missing file list, and the automatically selected partition is not searched in its place. See Troubleshooting → "File list discovery failed".
- Each file is read from the partition the file list gives for it. When that partition cannot be read, its files are skipped, and nothing is read from another partition in their place:
  - This happens when the partition cannot be opened (for example a partition that `fls` listed but that cannot be opened afterwards, or a partition number that the image does not have), or when opening it gives another filesystem than the one asked for (SurfSifter tries a filesystem at the start of the image first; a file read from it would be recorded for a partition it was not read from).
  - The run log has a warning, `manifest.json` has a note (`Skipped N … on partition P: the partition could not be opened (…)`, or `… opening the partition gave partition 0 instead`) and lists the files under `skipped_files` (path, partition, reason), and the run ends with `partial`, also in **Audit → Statistics**. The files of the other partitions are extracted as usual.
  - A file that the file list gives but that cannot be copied (for example it cannot be read on its partition) also makes the run end with `partial`, with a note that names the file.
  - This applies to every extractor that uses the file list, and to Filesystem Images. Before, most of these extractors stopped without `manifest.json`, or ended with `ok` and a note at most; many also copied the file from the filesystem that opened in place of the partition.
- No extractor searches only the automatically selected partition for its files. The carvers work on the whole image, and the IE history, cookie, download and cache metadata extractors ingest the output of IE / Edge WebCache, which uses the file list.
- Two Windows or macOS installations on one image are kept apart. Registry Reader and macOS Plist Reader record the partition of the hive or plist in every finding, and DPAPI Decrypt treats every partition as one unit: the hives of a partition unlock only the master keys of that partition, and its keys decrypt only browser data of that partition (see System extractors). The OS Artifacts tables, including the DPAPI tables, have a **Partition** column, and the reports System Summary, Installed Applications and Application Execution separate the findings by partition when they come from more than one.
- Directory evidence is one filesystem without a partition number, and no other partition of it can be opened:
  - The file list of directory evidence is made by a walk of the folder when the folder is added with **Add Folder**, or by a run of **File List** (see Extractors → System → File List → Directory evidence). Its rows have no partition number (-1), so every extractor that finds its files through the file list reads them from the folder, as it reads the files of an image from their partition. No extractor treats a folder differently from an image.
  - The rows of a file list that was imported from a CSV in an earlier version are kept and used as before; the following also applies to them.
  - A file that the file list records without a partition number is read from the evidence folder. Rows with partition 0 or -1 count as rows without a number.
  - A file that the file list records with a partition number (1, 2, ...) is not read, also when every row has the same number. The extractor skips it: the run log has a warning, `manifest.json` has a note (`Skipped N … on partition P: the evidence has no EWF paths, so the partition cannot be opened`) and lists the file under `skipped_files`, and the run ends with `partial`. Otherwise a file with the same path in the folder would be copied and recorded for a partition it was not read from.
  - Chromium Extensions searches the whole evidence folder as soon as the file list has one of its files without a partition number. What it finds there is recorded for the folder, also at a path that the file list gives for a skipped partition; a note in `manifest.json` says so.
  - Chromium Cache searches the evidence folder once for all its rows without a partition number. The cache files are recorded with the number that the file list gives for those rows (0 or -1). If it gives both, they are recorded as 0, and each cache file is copied only once.
- Firefox Cache and other partitions:
  - Firefox Cache copies files from every partition, with and without SleuthKit `icat`. Without `icat`, each partition is opened and read file by file, as in the other extractors; a partition that cannot be opened is skipped as above.
  - `icat` needs the offset of the partition in the image. A partition whose offset is not known (the partition table could not be read) is skipped (reason: `the offset of the partition in the image is not known, so icat cannot read it`). Before, it was read at the start of the image.

## Audit logging
- The application maintains an **append-only** audit log of processing steps.
- **Firefox Cache** records the SleuthKit `icat` calls it runs, one per cache file, in one `process_log` row per run (task `icat`); the command, exit code and error output of each call are in the run's manifest and in `extracted_files` (`metadata_json`). See Firefox extractors.

## Deterministic outputs
- Extractors are designed to be repeatable on the same inputs.
- Outputs are intended to be stable and defensible for forensic review.

## Cases with several evidences
- Opening a case creates a tab for every evidence, but an evidence's data is only read when you show it. Hidden evidences run no counts or data queries, so opening a case with many evidences stays fast. Only the evidence database is opened and the saved log is read, so extraction and logging work for every evidence.
- Within an evidence, each sub-tab (File List, Browser Inventory, Download, Tags, Reports, Screenshots, Audit, ...) loads its data the first time it is shown. After extraction, ingestion or other changes, sub-tabs that are not visible reload when you next show them.
- The **Overview** counts (URLs, images, indicators, last extraction, tags) are loaded in the background while the Overview is shown. The labels read `Loading…` until the counts arrive, and `—` if they could not be read. Counts are remembered per evidence while the case is open, so switching back to an evidence shows them immediately. They are reloaded after changes made in this window that affect them, for example extraction, ingestion, purge, case-wide runs, tagging, list matching, hash checks, deduplication, downloads, file exports and report previews or exports (these record a process log entry, which can change "Last Extraction"). Counts computed while an extraction is still running are shown but not remembered. Reopening the case reloads them. If a second SurfSifter window or another program changes the same case, reopen the case to see current counts.
- Opening another case or closing an evidence tab stops the background work of all its sub-tabs.
