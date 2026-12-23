# Extraction (Tab)

![alt text](image-1.png)

## Purpose

- Modular extractor architecture with registry-based UI generation.
- Each extractor is a self-contained module with its own execution logic and ingestion logic. The state of its last run is shown on its card.
- The browser extractors have no settings: a run always extracts everything (every supported browser, every kind of data the extractor knows). Four extractors have settings that are changed in special cases, and only they have **Configure**: Filesystem Images, bulk_extractor, SwiftBeaver and DPAPI Decrypt.
- Documentation of each extractor you find in the section extractors.

## When to use

- When running extractors on an evidence item.
- When re-ingesting existing extractor outputs or purging ingested data.

## Data sources

- Evidence file system and extractor output folders.
- Case database for ingestion and run status tracking.

## Key controls

- Run All (batch extract + ingest) and Purge Data.
- Per-extractor Run Extraction and Ingest Results actions. **Configure** is on the card of an extractor with settings only (see Purpose); its settings are kept when the dialog is closed with **OK** and are used by the next run of that extractor, also by **Run All**.
- On every card, the state of the extractor's last run. **File List** also has a status row with the state of the file list; no other extractor has one. The results of every run are in **Audit → Statistics**.

## When output is reused

Each extractor writes its output to its own folder of the evidence, with a `manifest.json` that records how the run ended (`status`). Extractors that keep one folder per run (Chromium Cache, Firefox Cache, and Safari Cache, Extensions, Favicons, Reading List and Top Sites) write the `manifest.json` into the folder of the run, which is named by the run id; the run folder whose name sorts last is taken as the last run.

- **Run All** and the case-wide run do not extract again when the folder holds the output of an earlier run: they reuse it and ingest it. This holds for every run that did not end `error` or `cancelled` (for example `ok`, `partial` or `skipped`), also for the extractors that keep one folder per run, unless one of the cases below holds.
- The output of a run that ended `error` (for example "File list required", or a failed file list query) or `cancelled` is never reused. **Run All** and the case-wide run delete it, to extract again; the run log and the evidence log say `Output of the last run was not reused (status: …, run_id: …, N files); the output folder was deleted with everything in it, to extract again`. If the folder cannot be deleted (for example a file is locked), the extractor is not run and ends with "The output of the last run could not be deleted: …".
- **Run All** and the case-wide run also delete the output, to extract again, when one of the following holds. The run log and the evidence log give the reason in the same way, each followed by `; the output folder was deleted with everything in it, to extract again`:
  - No `manifest.json` of a run is found: `Output of the last run was not reused (no manifest.json of a run was found)`. This holds for a run that ended without writing its `manifest.json` (for example a run that ended because the program ended, or Firefox Cache after an error while it copies the files, which writes only `manifest.partial.json`), and at every run for SwiftBeaver and bulk_extractor, which write no `manifest.json`.
  - The `manifest.json` of the last run could not be read (for example an empty or cut-off file, text that is not JSON or not UTF-8, or an error of the disk): `(the manifest.json of the last run could not be read: …, …)` with the file (`manifest.json` or `<run folder>/manifest.json`) and the error. A `manifest.json` that is JSON but not an object: `(the manifest.json of the last run is not a JSON object: … holds …)`, for example `holds a JSON array`. **Run Extraction**, the automatic run of the Extraction tab and **Ingest Results** do not take these as a reason of their own: Run Extraction asks before it overwrites such output when the extractor reports output, the automatic run does not start the extractor when the extractor reports output (it has output from an earlier run), and Ingest Results leaves the manifest to the extractor, which refuses it or whose ingestion ends with the error and the database unchanged.
  - A run folder whose name sorts after the last one with a `manifest.json` has none (for example a run that ended before it wrote one): `(the folder named by a run id that sorts last, …, has no manifest.json)`.
  - More than one `manifest.json` may be the last run's (one in the output folder and one in a run folder, or one in another folder whose name sorts after the last run folder): `(more than one manifest.json may be the last run's: … and …)`.
  - The extractor reports no output it can reuse: `(the extractor reports no output it can reuse)`. The evidence log has this line at the level INFO, and the lines of the other reasons, also the one with the status, at the level WARNING; the run log has no levels. File List reports none, so its output is never reused.
  - The check itself failed: `(the check of the output failed: …)` with the error.

  An output folder that is empty is deleted without such a line. A folder that cannot be deleted ends the same way for each of these reasons as for `error` or `cancelled`: the extractor is not run and ends with "The output of the last run could not be deleted: …", and the line with the reason is not written.
- **Run Extraction** asks before it overwrites output that would be reused. The output of a run that ended `error` or `cancelled` is deleted without asking, so that no file of that run remains next to the new run's files; the evidence log records the deletion. A folder without `manifest.json` is left as it is: Chromium Cache resumes an interrupted run from its `manifest.partial.json`.
- **Ingest Results** refuses the output of a run that ended `error` or `cancelled`: "The last extraction of … ended with status '…'. Run the extraction again.", followed by the reason from the notes of `manifest.json` (for example `Reason: File list discovery for … failed (database error): database is locked`). **Run All** skips its ingestion with the same message, without the reason.
- **Run Extraction** and **Ingest Results** answer a check that ends on an error (whether the extractor can extract, or whether it can ingest) with their box "Cannot Run Extraction" or "Cannot Run Ingestion" and "The check whether it can run failed: …" with the error as the reason. Nothing is started. **Run All** lists such an extractor under **Failed** (see Run All summary).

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
- The ingestion opens the copy read-only, so the rows of the `-wal` are read and the copies of the database and of its `-wal` stay as they were copied. A missing copy of a file that `manifest.json` names stops the ingestion (see What an ingestion does with the earlier rows).
- SQLite writes the index `-shm` again when it opens the database, also read-only: the size and hashes of `-shm` in `manifest.json` describe the copy at the time of the extraction.
- A database that was copied in the middle of a write transaction has a hot `-journal`: SQLite would have to roll the unfinished transaction back before it reads, and refuses to do so read-only. The copy in the case folder and its `-journal` are kept as they were copied; the rows are read from a temporary copy in which SQLite has rolled the transaction back, so they are the rows of the last committed state. The application log, and for most extractors the run log, say `Hot rollback journal beside …: read from a rolled-back temporary copy; the copy in the case folder is unchanged`. The temporary copy is removed after the read. The rollback reads and changes only the files in the temporary folder: a record at the end of the journal that names another file (SQLite writes one for a transaction over several databases) is left out of the temporary copy, and the log says so.
- Output of an earlier version is ingested with the files it has. Its journal files were copied under other names (Safari History) or not at all (some extractors), so rows that are only in the `-wal` of such a run are read after a new extraction. Where an earlier run has a hot `-journal` beside the copy (Chromium History, Cookies, Downloads and Media History, Firefox History, Cookies and Downloads, Chromium Favicons & Top Sites, Safari Cache and Favicons), its rows are now read; before, that ingestion gave no row or rolled the journal back into the copy.

Chromium Browser Storage copies the folders of Local Storage, IndexedDB and Session Storage as a whole, with the journal files under their own names; its manifest names the folders, not the files in them. Safari Cache and Safari Favicons copy the files of their cache folder with code of their own: the journal files lie beside the copy of the database as well, but `manifest.json` lists them as files of their own, not under `companion_files`, and Safari Favicons copies only the journal files that the file list names.

## Registry hives and ESE databases in a dirty state

Windows writes a change of a registry hive first to the transaction logs beside the hive (`<hive>.LOG1` and `<hive>.LOG2`; `<hive>.LOG` on older systems) and to the hive itself later; since Windows 8.1 the hive can be about an hour behind. An ESE database (`WebCacheV01.dat`, the `container.dat` of Edge Legacy) has its log files (`V01*.log`) in the same way. On an image of a system that was not shut down, the last changes are therefore only in the logs, and the file itself is in a dirty state.

**The logs are not applied.** A hive or a database in a dirty state is read as the file itself is. Keys, values and records that were changed last can be missing or have their earlier content, and one that was deleted last is still in the file: it is read and shown like any other. So a finding from a dirty file may be out of date in both directions, and a key, value or record that is shown may no longer have existed when the image was taken. Applying the logs of a hive is planned (issue #245); the logs of a hive are not copied until then. IE/Edge WebCache copies the log files of its database, but nothing applies them.

A dirty file is reported, and the run still ends `ok` (extraction) or `success` (ingestion): the file was read in full.

- **What counts as dirty.** A hive whose two sequence numbers in the header differ, or whose header checksum is wrong. An ESE database whose database state in the header is anything but clean shutdown (usually dirty shutdown).
- **Extraction** (Registry Reader, IE Typed URLs, DPAPI Decrypt, IE/Edge WebCache, Edge Legacy Container): after the copy the header of the copy is read. `manifest.json` has the state of every copied hive and database under `transaction_state` (`state`: `clean`, `dirty` or `unknown`; for a hive the two sequence numbers and `checksum_valid`, for a database the number and the name of the database state). A dirty file gets a warning in the run log and the evidence log and a note in `manifest.json`, for example `Registry hive /Users/alice/NTUSER.DAT (partition 2) is in a dirty state (sequence numbers 185416 and 185415): its last changes are only in the transaction logs beside it (.LOG1, .LOG2), which are not read. Keys and values that were changed last may be missing, have their earlier content, or still be shown although they were deleted`.
- **Ingestion** (Registry Reader, IE Typed URLs, DPAPI Decrypt and Edge Legacy Container, and IE History, IE Cookies, IE Downloads, IE Cache Metadata and IE DOM Storage, which read the WebCache copy; IE/Edge WebCache itself only copies): the state is read from the copy itself, so the output of an earlier version is reported too. A dirty copy that the ingestion reads gets the same warning in the log of the ingestion and a row in **Audit → Warnings** (type `transaction_log_not_applied`, severity `warning`, category `registry` or `database`, the path in the evidence as source file). The rows are those of the latest ingestion of each extractor. A copy the ingestion does not read gets none: a cache container of Edge Legacy, and the SAM and SECURITY hives of DPAPI Decrypt when no boot key could be read from the SYSTEM hive.
- **`unknown`** is a copy that cannot be read, has no hive or ESE header (too short, another content), or has the header of a hive file that is not a primary file (a transaction log). It gets no warning of this kind; where the reader cannot open it, the reader reports that.
- **When the last changes matter**, read the file with its logs in a tool that applies them, on files exported from the image into a folder of their own, under their own names. For a hive: the hive with its `.LOG1` and `.LOG2`, opened in a registry tool that replays transaction logs. For an ESE database: the database with the log and checkpoint files of its folder (`V01*.log`, `V01.chk`), recovered with the ESE tools of Windows. Do not do this with the copies in the case folder: they are renamed (and the logs of a hive are not among them), their hashes are recorded in `manifest.json`, and a recovery writes into the database file.

## What an ingestion does with the earlier rows

An ingestion runs when **Ingest Results** is clicked, and for every extractor of a **Run All** or case-wide run, also when the output is reused (see above). The same three rules hold for every extractor.

**The latest ingestion replaces the earlier rows of the extractor.**

- Before an extractor writes, its earlier rows of the evidence are deleted in the tables it writes, whatever run wrote them. So after a second ingestion of the same output, and after a new extraction and its ingestion, every row of the extractor is there once.
- Only the extractor's own rows are deleted. Rows of another extractor in the same table stay (for example the URLs of Firefox History when Chromium History is ingested), and so do rows of another evidence.
- **Skip if data exists** (Run All) and **Skip if exists** (case-wide run) leave out the ingestion of an extractor that has rows of its own for the evidence. Rows of another extractor in the same table do not count, nor do rows that only list or warn about files (Browser Inventory, warnings, extracted files). One row is enough: the extractor is left out as a whole, also when its settings name more than before. DPAPI Decrypt is always ingested, because it also decrypts the cookies and passwords of other extractors.
- Bulk Extractor and Swiftbeaver follow the same rule; they no longer ask **Overwrite** or **Append**, and the run dialogs have no **Append** mode. Both import what their settings name, and an ingestion replaces only that: with Bulk Extractor set to URLs, the e-mail addresses of an earlier ingestion stay, and with the pictures switched off the earlier pictures stay.
- Registry Reader has no **Purge existing** option any more: its ingestion replaces its own findings and leaves those of macOS Plist Reader.
- The warnings of an extractor (**Audit → Warnings**) are replaced with its rows. Chromium Extensions records warnings during the extraction too (unknown manifest keys, files no extractor reads); it keeps them in `manifest.json` (`extraction_warnings`) and writes them again at every ingestion. Output of an earlier version has no such entry: when it is ingested again, the warnings of its extraction are not written again. Extract again to get them.
- Not replaced: the list of extracted files (**Audit → Extraction**) keeps the files of every run, the run records in `process_log` are never changed, and the file list (File List) keeps the entries it has and adds new ones. Bulk Extractor and Swiftbeaver are the exception for the list of extracted files: they write their carved files into it at ingestion, so these entries are replaced with their pictures.

**An ingestion completes, or the database stays as it was.**

- An ingestion is one transaction. Until it is complete, the tabs show the rows of the earlier ingestion.
- **Cancel** during an ingestion takes everything back: the rows of the earlier ingestion stay. The log says that the ingestion was cancelled, and **Audit → Statistics** and `process_log` show `cancelled`.
- An ingestion that fails takes everything back as well. A file that `manifest.json` names and that is missing, or a manifest that is missing, ends the ingestion as failed. So does an error while writing that leaves no row of the ingestion. The message and the evidence log give the reason. If one file cannot be written and the others can, the ingestion ends partial (next point).
- Where an extractor can still read part of its output (one profile of three is damaged), it keeps what it could read. The ingestion then ends **partial**: the rows that could be read replace the earlier ones, and the message, the run log and the evidence log name what is missing.
- While an ingestion runs, another change to the same evidence (for example setting a tag) waits up to 10 seconds and then fails with "database is locked". Try again when the ingestion has ended. Reading is not held up.

**Disk space.**

- An ingestion writes into the database of the evidence in the case folder. Until the ingestion is complete, everything it writes stays in the journal file of that database (the file of the same name with `-wal` at its end). The `-wal` file grows to about the size of the rows the ingestion writes, as they are stored in the database with their indexes; an ingestion that replaces earlier rows lets it grow to about their size already while it deletes them. When the ingestion is complete, the rows are copied into the database, which grows by what is new.
- So a first ingestion needs, at its largest, about twice the size of its rows on the disk of the case folder. An ingestion of the same output made again needs about the size of the rows it replaces, and about 1.5 times that size when the URL search index (built in the background while the **URLs** tab is shown, see [[features/urls/Overview|URLs]] › Search index) covers the URLs it replaces: deleting them then changes the index as well. Measured with 10,000,000 URLs (5.6 GB in the database): the first ingestion let the `-wal` file grow to 5.6 GB and the database by 5.6 GB; ingested again, the `-wal` file grew to 5.7 GB and the database by 129 MB. Measured with 1,000,000 URLs ingested again with the URL search index built: the `-wal` file grew to 1.31 times the size of the replaced rows and the database by 0.21 times.
- When an ingestion that has started ends (complete, failed or cancelled), the space of the `-wal` file is given back: the file is emptied. The run log has no line for this; the application log has one. If another connection has a read open at that moment that began before the rows were copied from the `-wal` file into the database (for example a tab that started loading rows while the ingestion was running), or writes at that moment, the file cannot be emptied. The run log and the evidence log then say `Journal file (-wal) of the evidence database not cut back after the ingestion: another connection was reading or writing the database at that moment`, and that the file keeps its size until a later ingestion of the same evidence empties it or the last connection to the database is closed. The application closes its connections before another case is opened, and when it is closed if its background tasks end in time; otherwise the file can keep its size until the case is next opened and closed. If the emptying fails or cannot be tried, the run log and the evidence log say that the file was not cut back and why. None of this changes the status of the ingestion.
- An ingestion that does not start leaves the file as it is, unless the free space was too little at first (next point): then emptying the file is tried once, and when it was emptied the free space is compared once more, because a file left large by an earlier ingestion holds space that the new one would use again. If the file cannot be emptied then, the run log and the evidence log say so in the same way.
- Before an ingestion starts, the free space on the disk of the evidence database is compared with an estimate of what it needs: 1.5 times the size of the earlier rows of the extractor that the ingestion replaces (their share, by number of rows, of the pages of their tables and of the indexes of those tables), plus a reserve of 256 MB (268,435,456 bytes). 1.5 is the largest need measured, 1.52 (1.31 for the `-wal` file and 0.21 for the growth of the database, see the point above), rounded; the reserve covers the rest. When less is free (after the `-wal` file was emptied, if it could be), the ingestion does not start and ends `error`: the message gives the space needed, what it is made of, and the free space of the last comparison. The content of the database is not changed.
- A first ingestion, which replaces no rows, is compared with the reserve alone, because nothing known before it says how much it will write. The check therefore catches a disk that is nearly full, not every ingestion that will not fit. An ingestion that runs out of space while it writes ends `error` (SQLite's message is "database or disk is full"), and the database stays as it was.
- The check is not made when the path of the evidence database, the free space on its disk or the layout of the tables it replaces rows in cannot be read, or when the check fails for another reason; the run log and the evidence log say so, and the ingestion starts. When the earlier rows cannot be counted or their size cannot be read (for example because the SQLite in use has no `dbstat`), only the reserve is compared, and the run log and the evidence log say why.

**Tags and pictures.**

- A tag on a replaced row is carried over to the new row that says the same: every stored value is equal, and the row belongs to the same thing (an IndexedDB entry to the same database of the same site, a form field of a session to the same tab). Not compared: the run id, the extractor version, the time of the ingestion, what **DPAPI Decrypt** wrote into the row, and what earlier versions stored wrongly: First Seen, Last Seen and the details of a Chromium Cache URL (#256), Last Seen of a Safari Cookies URL (#258), and of the Firefox extractors (#233) the expiry and SameSite of a cookie, the value and end type of a permission, the state of a download, the times and notes of a saved login and the notes of a deleted form entry. When several new rows are the same without these values, the tag goes to the one that is equal in them too, otherwise to the one at the same place in the order if there are as many as before, and else to the first. The tag is on the new row after the ingestion.
- A tag whose row has no equal row in the new ingestion is removed, because the row it was set on is no longer there. The run log and the evidence log name each such tag with its table and what the row was (`Tag removed: 'Relevant' on urls (url=...)`).
- A picture is stored once per evidence and keeps its row, and so its tags, as long as any extractor finds it. A picture that no extractor finds any more after an ingestion is removed from the **Images** tab; its tags are named in the log in the same way. Its matches against hash lists are removed with it; the log names the picture and the lists (`Hash list match removed with its picture: ...`). The file in the case folder is not deleted.
- The values **DPAPI Decrypt** wrote into cookies, saved logins and credit cards are not in the new rows of these extractors. Run **DPAPI Decrypt** again after their ingestion.
- Matches of a replaced URL against reference lists are deleted with the URL. Run **Match Against Reference Lists** again.
- A download keeps its URL text and its own tag, but loses its link to the URL row.
- The timeline points at the old rows until it is built again.

**The status says what happened.**

| Status | What it means | What the database holds |
| --- | --- | --- |
| `success` | Everything was ingested. | The new rows. |
| `partial` | The extractor kept what could be read and names what is missing. | The new rows, without the missing part. |
| `error` | The ingestion failed; the reason is given. | What it held before. |
| `cancelled` | The ingestion was cancelled. | What it held before. |

- **Ingest Results** shows the rows written per table when it ends, "Ingestion Partial" with what is missing, or "Ingestion Failed" with the reason. A cancelled ingestion is said in the log.
- Below the rows written, the message says how many earlier rows were replaced, how many tags were carried over, how many tags were removed, how many pictures were removed and how many matches against hash lists went with them (each line only when there is something to say). **Run All** writes the same lines into its log under the extractor.
- The numbers are the rows written, counted in the database. The **Browser Inventory** row of a file counts as a row; a warning does not, and neither does an entry of Bulk Extractor or Swiftbeaver in the list of extracted files. So an ingestion of these two that reported errors and wrote no picture and no other row ends `error`, and the earlier pictures stay.
- An ingestion that reported errors and wrote nothing but Browser Inventory rows (its only file is damaged) never replaces earlier rows. If the extractor has earlier rows, it ends `error` and they stay. If it has none, it ends `partial`: the file is then listed in the Browser Inventory with its error.
- When very many files cannot be read, the message and `process_log` keep the first 50 errors and say how many more there were; the run log names every one.
- `process_log` records the status of every ingestion in its `status` column, the number of rows written, and in `stderr` the reason of a failed ingestion or what a partial one lacks. Its `exit_code` is 0 for `success` and `partial`, and 1 for `error` and `cancelled`.
- The card of an extractor shows the last ingestion that was kept; a partial one is marked "partial".

**A file that is read in part.** A file of the evidence can be damaged in one place and readable in the rest. These extractors store what can be read and say what was not (#208, #233): Chromium History, Chromium Downloads, Chromium Cookies, Chromium Autofill, Chromium Favicons & Top Sites, Media History, Chromium Bookmarks, Site Engagement, Site Permissions, Transport Security, Browser Config, Sync Data, Embedded Chromium Artifacts, Chromium Extensions, Chromium Sessions, Firefox History, Firefox Cookies, Firefox Bookmarks, Firefox Downloads, Firefox Permissions, Firefox Favicons, Firefox Autofill & Credentials, Safari History, Safari Cookies, IE History, IE Cookies, IE Downloads and IE Cache Metadata. In Chromium Cache, Browser Storage and the other extractors of Firefox, Tor, Safari and Internet Explorer, some of these failures still look like an empty table (the lists are in #233).
- `processing.log` and the run log get one warning per reason, with the path of the file in the evidence and its copy in the case folder, for example `Firefox History <path> (copy <copy>): typed input not read: the query on moz_inputhistory failed: database disk image is malformed`.
- `… not read: …` is a part of which nothing was read, `… not read in full: … stopped after N row(s)` one that was read up to an error. `… N row(s) not read, the first: …` counts single rows that hold a value that cannot be used, and `… N value(s) of kept row(s) not read …` values that a row can do without (the title of a page, for example): the row is stored without the value. For the four WebCache extractors, Safari Cookies and those of JSON and session files, other words can stand for the rows, such as `record(s)`, `entry(s)`, `setting(s)`, `command(s)`, `cookie(s)` or `page(s)`. Only the reason of the first one is given.
- Chromium History is stricter: one row that cannot be read costs its whole part, the visits or the search terms (see Chromium Family → ChromiumHistoryExtractor).
- Chromium Extensions reads the manifests and the state files during the extraction. There it is the extraction that ends `partial`; its warnings are in the run log and in the notes of the `manifest.json` in the output folder, name the partition instead of the copy, and there is no Browser Inventory row. The ingestion after it can end `success`.
- The Browser Inventory row of the file has the ingestion status `partial` and the reasons as its note (at most 50). The file counts as failed, so the ingestion does not end `success`.
- A file of which something could not be read and that gave no row at all is an error: status `error` in the Browser Inventory. In Chromium History that is a file of which neither part could be read.
- A file whose tables are there and empty is `ok`. So is one without a table or column that only newer (or only older) versions of the browser have.
- Firefox Cookies, Bookmarks, Downloads, Permissions, Favicons and Autofill & Credentials limit the long texts of one file (each over 2,000 characters): together eight times the size of the file, and at least 64 MB. No browser writes as much; a small file can be made in which many rows share one long text. A row or a value beyond the limit is left out and counted (`the long texts of the file are together more than …`).
- What the libraries do not report is not seen: a page of a WebCache that is overwritten with zeros reads as one without records.

**Cases from an earlier version.**

- A case can hold the rows of an extractor several times (one set per extraction that was ingested). They are removed the next time the extractor is ingested: one set stays.
- 14 tables that several extractors write (Browser Config, Extensions, Favicons, Top Sites, Local Storage, IndexedDB, Storage Keys, Auth Tokens, Sync Data, OS Artifacts and the list of the Browser Inventory) did not record which extractor wrote a row. When the evidence database is opened with this version, each row is given its extractor where that is certain: the run of the row is recorded for exactly one extractor that writes the table. A row for which it is not certain is left as it is and is not replaced by a later ingestion; the application log says how many such rows a table has. To remove them, use **Purge Data** and ingest again.

## Run records (process_log)

Every extraction and every ingestion has one row in `process_log` of the evidence database (task `extract:<extractor>` and `extract:<extractor>:ingest`).

- **One run id per extractor run.** The extraction row, its `manifest.json`, the rows it writes, **Audit → Statistics** and the ingestion row of that output carry the same `run_id` (time of the start in UTC and 8 random hex characters, for example `20261211T080000_3fa2c1d9`). An ingestion takes the run id of the output it reads (Bulk Extractor and Swiftbeaver keep it in `extraction_info.json`); an output of an earlier version without one gets a run id of its own.
- **Run All and the case-wide run** have a batch id, in the `command` of each of their rows (`batch_id=…`). An output that was reused keeps the run id of the run that wrote it, and its row says so in `command`.
- **Counts.** `records_extracted` of an extraction row is what the run found, as in **Audit → Statistics** (empty when the extractor reports no count); `records_ingested` of an ingestion row is the rows the ingestion wrote. Each count is on the row of its own step.
- **A step that did not run** has a row too: `skipped` (exit code empty) when the extractor refused it, for example "No History files in the file list", or when its output cannot be ingested; `error` (exit code 1) when its check failed. The reason is in `stderr`. A skipped row is not shown as the last extraction of the evidence.
- **A row is written once.** When its step has ended, nothing changes it: a later ingestion or the statistics do not rewrite an earlier row.
- **Chromium Cache** resumes an interrupted run in the folder of that run: the resumed run has a run id of its own, and a note in its `manifest.json` names the run it resumed.
- **External programs.** Every call of an external program during an extraction has a row of its own, written before the program starts and finished when it ends: SleuthKit `fls` (File List, one row per partition and pass), `bulk_extractor` and `swiftbeaver`. A case made by an earlier version also has such rows for `foremost`, `scalpel`, `ewfmount` and `fusermount`, the programs of the removed extractors Foremost Carver, Scalpel and Browser Carver. Firefox Cache records its `icat` calls in one row per run (see Firefox extractors). The row has the program as task, the exact command line in `command`, the run id, the extractor name `<extractor>:<program>` (for example `bulk_extractor:bulk_extractor`, `file_list:fls`; such a row never counts as a run of the extractor), the run folder in `log_file_path`, the exit code of the program (empty when it could not be started or did not end in time, negative when it was ended after **Cancel**), its error output in `stderr` (cut after 100,000 characters, in the row and in the record of the manifest, which then give its full length in `stderr_characters`), the status (`success` for exit code 0, `error`, `cancelled`; a case made by an earlier version can have `partial` for a Browser Carver run stopped by its size or file limit) and in `warnings_json` the path and version of the program and its arguments. The manifest of the run names every call with the id of its row (`fls_calls`, `tool_calls`, or `tool_call` in `extraction_info.json`). A row that cannot be written does not stop the run; a note in the manifest says so. A row whose program ended with an exit code other than 0 is listed by the **Process Log Consistency** check, also a program ended after **Cancel** or by a limit (negative exit code); a program that could not be started or did not end in time has no exit code and is not listed there, its row has the status `error`. `fls` can end with an error on a partition without a file system (for example Microsoft reserved), and that is listed too.
- **Hash check** (Images), **List matching** (File List) and **Deduplicate URLs** have a row of the same form (tasks `hash_check`, `file_list_matching`, `url_deduplication`), with a run id that their matches carry too, and `records_ingested` the number of matches written or duplicates removed. A cancel or an error after matches of a list were kept ends `partial`, with the reason in `stderr`; `cancelled` and `error` mean that nothing was written. One exception: when the rollback of a failed deduplication fails too, its `error` row says in `stderr` that it is not known whether URLs were changed.

## Cancel in Run All and the case-wide run

**Cancel All** in the **Run All** dialog, and **Cancel** in the dialog of the case-wide run, stop the run. Closing the window of the dialog does the same.

- The extractor that is running is told at once and stops at its next check. No further extractor starts, and the case-wide run starts no further evidence.
- Until the run has ended, the dialog stays open, its button says "Cancelling..." and cannot be pressed again. When an extractor is running, **Run All** names it ("Waiting for … to stop.").
- Some extractors check only between two steps. Bulk Extractor and Swiftbeaver stop their tool when it writes its next line.
- If Cancel comes while the next extractor is being prepared, that extractor is not started.

What Cancel leaves:

- An extraction that was cancelled: its run record in `process_log` has the status `cancelled` and exit code 1.
- If the extractor had started, its `manifest.json` says `cancelled`, also when the extractor did not see the cancel and wrote another status: that status is kept in `status_written_by_extractor`, and a note names it. An extractor that wrote no `manifest.json` gets one with the status `cancelled`. A `manifest.json` that cannot be read is renamed to `manifest.json.unreadable` (with a number added if that name is taken) and a new one with the status `cancelled` is written in its place; a note in the new one names the renamed file. The evidence log says when the run gave the manifest the status `cancelled` or wrote a new one. The output is not reused and not ingested (see When output is reused).
- If the manifest cannot be changed or written, the output is not deleted: the run log, the evidence log and the summary say that it may be reused or ingested by a later run as if it were complete.
- An extractor that ends with an error after the cancel is still counted as cancelled. The error is in the run log, in the evidence log, in `stderr` of its `process_log` record and in a note of its manifest.
- A statistics run that the cancelled extractor started shows the `CANCELLED` badge in **Audit → Statistics**, also when the extractor had finished it with another status.
- An ingestion that was cancelled changed nothing: the rows of the earlier ingestion stay (see What an ingestion does with the earlier rows).
- Extractions that ended before Cancel keep their output; those this run had not yet ingested are not ingested.
- The run log names the extractor that was cancelled, for example `❌ Extraction cancelled for … - its output is not reused or ingested`, `❌ Extraction cancelled for … - it was not started` when Cancel came before it started, or `❌ Ingestion cancelled for … - the database was not changed, the rows of an earlier ingestion stay`.

## Cancel in Run Extraction

**Cancel** in the dialog of **Run Extraction** stops the extraction of that one extractor. It is recorded as in **Run All** (see What Cancel leaves, above), also for an extractor that does not see the cancel and ends as if it had completed:

- its run record in `process_log` has the status `cancelled` and exit code 1, with "The extraction was cancelled" in `stderr`, or the error the extractor ended with after the cancel;
- its `manifest.json` says `cancelled` (one is written where the extractor wrote none), so its output is not reused and not ingested; the next **Run Extraction** deletes it. **Run Extraction** does not always empty the output folder before a run (File List keeps it, Chromium Cache resumes from it): when the cancelled run wrote no manifest of its own and the folder holds the manifest of an earlier run, that manifest is the record of the earlier run and is left as it is; the evidence log says that the output folder is not marked as cancelled, and the log panel says that its output could not be marked and may be reused or ingested by a later run;
- a statistics run that the extractor started shows the `CANCELLED` badge in **Audit → Statistics**;
- the card does not show the run as the last successful extraction.

The log panel says "… extraction cancelled; its output is not reused or ingested.", after the errors the extractor reported. No message box is shown, also when the extractor ended with an error after the cancel. bulk_extractor and SwiftBeaver end their program at once (see the page Carvers).

## Run All summary

When **Run All** ends, a dialog groups the extractors by how their run ended:

- **Succeeded**: extraction and ingestion ended without problems.
- **Partial**: the run did not extract everything it found, or its ingestion ended `partial` (the run log names what was not ingested). The `manifest.json` of the run says `partial`, for example because a file could not be copied, a partition could not be read, or `fls` failed on a partition (File List). The group lists the extractor names. The run log (for the case-wide run: the evidence log) and the notes of `manifest.json` say which files or partitions are missing; **Audit → Statistics** shows the run with the `PARTIAL` badge.
- **Skipped**: the extractor could not run (for example nothing to extract), or its ingestion was skipped. With **Skip if data exists**, an extractor whose output was reused and had been ingested is listed under **Succeeded** (under **Partial** if that ingestion ended `partial`), and its statistics stay as they were. It is listed here if the statistics know no complete ingestion of the output that is there: it was extracted again, or its ingestion did not run, failed or was cancelled (always for Chromium Embedded Artifacts, Safari Cache and Safari Favicons, whose ingestions the statistics do not record). Its rows can then be those of an earlier output, until **Ingest Results** replaces them.
- **Failed**: extraction or ingestion failed, with the reason: for an extraction, the error the extractor reported (for example `Extraction failed: bulk_extractor not available: Tool not found in PATH`), or "The extraction returned failure" when it reported none. An extraction whose `manifest.json` says `error` is listed here also when the extractor returned success, with the error the extractor reported, else "The manifest of the run says error". A failed ingestion changed nothing: the rows of the earlier ingestion stay. This group also lists an extractor whose check (whether it can extract, or whether it can ingest) ended on an error: "The check whether it can run failed: …" with the error, which is also in the run log and the evidence log. The run goes on with the next extractor.
- **Cancelled**: Cancel reached the extraction or the ingestion of the extractor while it ran, or came while its extraction was being prepared, so it was not started (see Cancel in Run All and the case-wide run). It is not listed under **Failed** or **Skipped**.

An extractor whose output was reused keeps the outcome of the run that wrote it: reused output of a partial run is listed under **Partial**. A partial run whose ingestion failed is listed under **Failed**.

The headline says "Run All completed with warnings." when there is a partial run but no failure, "Run All completed with some failures." when an extractor failed, and "Run All was cancelled." after Cancel. Without partial runs the dialog is the same as before.

If **Run All** ends on an error of the program before it can show the summary, the dialog closes and a box says "Run All ended on an error." with the error. The extractors that ended before keep their results; the run log and the evidence log have the details. The case-wide run does the same ("Case-wide processing ended on an error."); there, an evidence whose run ended on such an error is counted as **Failed**, and the next evidence runs.

The case-wide run (Case tab → **Extract & Ingest All Selected**) counts evidences: an evidence with a partial run and no failed extractor is counted as **Partial**, not as succeeded. Below the counts, every evidence with partial runs is listed with the names of those extractors, also an evidence that has a failed extractor or whose run was cancelled. The dialog is titled "Completed with Warnings" when there are partial runs but no failed evidence. After Cancel it is titled "Cancelled": the evidence whose run was cancelled is counted as **Cancelled**, not as skipped, and the extractors that Cancel stopped or kept from starting are listed with it.

## Outputs

- Status reporting
- Extracted files written to the case folder.
- Ingested artifacts stored in the case database.

## Subtabs

- None

## Notes

- Modular extractor architecture with registry-based UI generation.
