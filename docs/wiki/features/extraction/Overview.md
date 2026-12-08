# Extraction (Tab)

![alt text](image-1.png)

## Purpose

- Modular extractor architecture with registry-based UI generation.
- Each extractor is a self-contained module with its own configuration UI, execution logic and ingestion logic. The state of its last run is shown on its card.
- Documentation of each extractor you find in the section extractors.

## When to use

- When configuring and running extractors on an evidence item.
- When re-ingesting existing extractor outputs or purging ingested data.

## Data sources

- Evidence file system and extractor output folders.
- Case database for ingestion and run status tracking.

## Key controls

- Run All (batch extract + ingest) and Purge Data.
- Per-extractor Configure, Run Extraction, and Ingest Results actions.
- On every card, the state of the extractor's last run. **File List** also has a status row with the state of the file list; no other extractor has one. The results of every run are in **Audit → Statistics**.

## When output is reused

Each extractor writes its output to its own folder of the evidence, with a `manifest.json` that records how the run ended (`status`).

- **Run All** and the case-wide run do not extract again when the folder holds the output of an earlier run: they reuse it and ingest it. This holds for every run that did not end `error` or `cancelled` (for example `ok`, `partial` or `skipped`). Extractors that keep one folder per run (Chromium Cache, Firefox Cache, and Safari Cache, Extensions, Favicons, Reading List and Top Sites) and File List are extracted again by every run, as before.
- The output of a run that ended `error` (for example "File list required", or a failed file list query) or `cancelled` is never reused. **Run All** and the case-wide run delete it and run the extractor again; the run log and the evidence log say `Output of the last run was not reused (status: …, run_id: …, N files)`. If the folder cannot be deleted (for example a file is locked), the extractor is not run and ends with "The output of the last run could not be deleted: …".
- **Run Extraction** asks before it overwrites output that would be reused. The output of a run that ended `error` or `cancelled` is deleted without asking, so that no file of that run remains next to the new run's files; the evidence log records the deletion. A folder without `manifest.json` is left as it is: Chromium Cache resumes an interrupted run from its `manifest.partial.json`.
- **Ingest Results** refuses the output of a run that ended `error` or `cancelled`: "The last extraction of … ended with status '…'. Run the extraction again.", followed by the reason from the notes of `manifest.json` (for example `Reason: File list discovery for … failed (database error): database is locked`). **Run All** skips its ingestion with the same message, without the reason.

## Names of the copies

Several extractors name a copy after its file in the evidence (a file name, the folders of a path, a user or a profile): Chromium Browser Storage, Cookies, Bookmarks and Favicons & Top Sites; Firefox Cache and Permissions; IE INetCookies, IE DOM Storage and Edge Legacy Reading List; Safari Cache and Favicons; Filesystem Images. One rule holds for them:

- A name that is usable as a file name on Linux, Windows and macOS stays as it is. Ordinary evidence gives the names you expect.
- A name that is not usable is changed, and gets `~` and eight hex characters (of the SHA-256 of the original name) at its end: a character that is not allowed in file names (`\ / : * ? " < > |`, control characters) becomes `_`, dots and spaces at the end are removed, a device name of Windows (`NUL`, `COM1.txt`) gets `_` in front, and a name longer than the limit is cut. A part of a path is never `.` or `..`.
- The copy lies in the output folder of its extractor.
- Two files of the evidence do not share one copy. The second file that would get a name gets a number: `name_2.ext`, or `name_2` for a name without a short extension; Firefox Cache adds a counter at the end (`name_1`). Chromium Browser Storage and Safari Favicons number the folder of the second source instead (`alice_2`), so that a database stays with its journal files. Names are compared without case: of two files whose paths differ only in case, the second gets a number, and the case folder can be moved to a file system that ignores case.
- A copy does not get the name of a file the extractor writes itself (for example `manifest.json`).

The `manifest.json` of the run gives the path in the evidence and the path of the copy for every file (relative to the output folder of the extractor; runs of earlier versions hold absolute paths, which are read as described in Evidence and Cases → Case directories), so a changed or numbered name can always be traced to its source. The other extractors build the name of a copy from the partition, the user or profile and a short hash of the path.

## SQLite journal files

A browser keeps the last changes of an SQLite database in files beside it: `<database>-wal` (write-ahead log, with its index `<database>-shm`) or `<database>-journal`. Rows that were written last can be only in the `-wal`. SQLite reads these files only if they lie beside the database under exactly that name. One rule holds for every extractor that copies an SQLite database of the evidence (Chromium Autofill, Cookies, Downloads, Favicons & Top Sites, History and Media History; Firefox Autofill, Bookmarks, Browser Storage, Cookies, Downloads, Favicons, History and Permissions; Safari History, Cache, Favicons and Browser Storage; macOS Plist Reader for `QuarantineEventsV2`):

- The `-wal`, `-journal` and `-shm` of the database are read by their path beside the database, from the partition the database was read from, and copied beside its copy under the name of the copy plus the suffix (`p0_alice_1a2b3c4d_History-wal`). The filesystem is not searched.
- `manifest.json` lists them under `companion_files` of the database, each with its path in the evidence, the path of its copy, its size and its MD5 and SHA-256. The audit of extracted files has a row for each of them, except for Firefox Browser Storage and Safari Browser Storage, which write no row to that table, and for a failed copy in Safari Cache and Safari Favicons, which is only a note in `manifest.json`.
- A file that the file list has and that cannot be copied is a failed copy: the run ends `partial`, and the notes of `manifest.json` name the file. A file that is not there and not in the file list (or only as deleted) is not an error.
- The ingestion opens the copy read-only, so the rows of the `-wal` are read and the copies of the database and of its `-wal` stay as they were copied. A missing copy of a file that `manifest.json` names stops the ingestion (see above).
- SQLite writes the index `-shm` again when it opens the database, also read-only: the size and hashes of `-shm` in `manifest.json` describe the copy at the time of the extraction.
- A database that was copied in the middle of a write transaction has a hot `-journal`: SQLite would have to roll the unfinished transaction back before it reads, and refuses to do so read-only. The copy in the case folder and its `-journal` are kept as they were copied; the rows are read from a temporary copy in which SQLite has rolled the transaction back, so they are the rows of the last committed state. The application log, and for most extractors the run log, say `Hot rollback journal beside …: read from a rolled-back temporary copy; the copy in the case folder is unchanged`. The temporary copy is removed after the read. The rollback reads and changes only the files in the temporary folder: a record at the end of the journal that names another file (SQLite writes one for a transaction over several databases) is left out of the temporary copy, and the log says so.
- Output of an earlier version is ingested with the files it has. Its journal files were copied under other names (Safari History) or not at all (some extractors), so rows that are only in the `-wal` of such a run are read after a new extraction. Where an earlier run has a hot `-journal` beside the copy (Chromium History, Cookies, Downloads and Media History, Firefox History, Cookies and Downloads, Chromium Favicons & Top Sites, Safari Cache and Favicons), its rows are now read; before, that ingestion gave no row or rolled the journal back into the copy.

Chromium Browser Storage copies the folders of Local Storage, IndexedDB and Session Storage as a whole, with the journal files under their own names; its manifest names the folders, not the files in them. Safari Cache and Safari Favicons copy the files of their cache folder with code of their own: the journal files lie beside the copy of the database as well, but `manifest.json` lists them as files of their own, not under `companion_files`, and Safari Favicons copies only the journal files that the file list names.

## When a run is ingested again

A run is ingested again by **Ingest Results** on output that was ingested before, and by a **Run All** or case-wide run that reuses the output (see above).

- Every extractor first deletes the rows of that run in the tables it writes, then writes them again. The run has the same rows afterwards as after its first ingestion. Rows of other runs and of other evidence stay.
- Extractors that can share a run id delete only their own rows: the four IE/Edge Legacy extractors that read the WebCache extraction, extractors whose old output has no run id in its manifest (ingested as run `unknown`), and Firefox Cache under **Run All**.
- Bulk Extractor and Swiftbeaver ask: **Overwrite** replaces everything the extractor wrote for the evidence (for Bulk Extractor, the artifact types and images it imports again); **Append** adds to what is there, also when the same output is ingested again.
- The new rows have new ids:
  - **A tag on a replaced row is lost.** The new row has no tag; the **Tags** tab still counts the old one. Tag the rows again.
  - Matches of a replaced URL against reference lists are deleted with the URL. Run **Match Against Reference Lists** again.
  - A download keeps its URL text and its own tag, but loses its link to the URL row.
  - The timeline points at the old rows until it is built again.
- A file that `manifest.json` names and that is missing stops the ingestion before the delete: the missing files are named as errors, the run is shown as `failed`, and the rows of the run stay (see Evidence and Cases → Case directories).
- The delete and the insert are not one transaction (except for Sync Data): an ingestion that fails after its delete leaves the run with fewer rows until it is ingested again.
- A case from before this was fixed (#132) can hold a run's rows several times. They stay until that extractor's run is ingested again; then every copy of the run is removed and one set is written. This does not repair IE/Edge Legacy output whose manifest has no run id, or rows from earlier Bulk Extractor ingestions with **Append**.

## Run All summary

When **Run All** ends, a dialog groups the extractors by how their run ended:

- **Succeeded**: extraction and ingestion ended without problems.
- **Partial**: the run did not extract everything it found. The `manifest.json` of the run says `partial`, for example because a file could not be copied, a partition could not be read, or `fls` failed on a partition (File List). The group lists the extractor names. The run log (for the case-wide run: the evidence log) and the notes of `manifest.json` say which files or partitions are missing; **Audit → Statistics** shows the run with the `PARTIAL` badge.
- **Skipped**: the extractor could not run (for example nothing to extract), or its ingestion was skipped.
- **Failed**: extraction or ingestion failed.

An extractor whose output was reused keeps the outcome of the run that wrote it: reused output of a partial run is listed under **Partial**. A partial run whose ingestion failed is listed under **Failed**.

The headline says "Run All completed with warnings." when there is a partial run but no failure, "Run All completed with some failures." when an extractor failed, and "Run All was cancelled." after Cancel. Without partial runs the dialog is the same as before.

The case-wide run (Case tab → **Extract & Ingest All Selected**) counts evidences: an evidence with a partial run and no failed extractor is counted as **Partial**, not as succeeded. Below the counts, every evidence with partial runs is listed with the names of those extractors, also an evidence that has a failed extractor. The dialog is titled "Completed with Warnings" when there are partial runs but no failed evidence.

## Outputs

- Status reporting
- Extracted files written to the case folder.
- Ingested artifacts stored in the case database.

## Subtabs

- None

## Notes

- Modular extractor architecture with registry-based UI generation.
