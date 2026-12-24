# SurfSifter — Agent Briefing

Single source of truth for AI agents (Claude Code, Copilot, Codex, Cursor, etc.).
Read fully before any change. Task-specific workflows live in [`prompts/`](prompts/README.md).

---

## Mission

Forensic workstation that reads EWF images **without mutating evidence**, extracts browser/OS artifacts, and produces investigator-ready reports with deterministic outputs and append-only audit logs.

Used in legal proceedings — integrity violations can invalidate evidence.

---

## Forensic Integrity (Non-Negotiable)

- Evidence sources are **always read-only** — never write to source images
- All writes target the **case workspace only**
- Every external tool invocation **must** be logged via `core.audit_logging` and `process_log` helpers
- **Deterministic outputs**: no timestamps, random IDs, or non-deterministic logic in `core/`
- **Report PDF determinism**: generated PDFs in `reports/` must preserve stable investigator-visible content, ordering, and labeling for a fixed renderer/version environment; renderer metadata does not need to be byte-identical across runs, and the selected external renderer/version must be auditable
- **Append-only audit logs** — never delete or modify audit entries
- Evidence access **only** via `core.evidence_fs.EvidenceFS` subclasses (`PyEwfTskFS`, `MountedFS`)

---

## Critical Rules

**DO:**
- Run tests before committing: `poetry run pytest -n auto -m "not gui_offscreen and not gui_live and not slow and not compat" -q`, and the GUI suite (see "Testing")
- Use `core.database.helpers.*` — never raw SQL in UI code
- Use `core.evidence_fs` for evidence access
- Show text in the GUI as plain text with `app.common.gui_text` (see "GUI Text")
- Place new UI code in `src/app/features/<feature>/`
- Keep extractors self-contained in `src/extractors/` (no `src/app/` imports)
- Check the migrations directory for the current highest number before adding migrations

**DON'T:**
- Modify existing migration files
- Import between feature modules (`features/*` may not import other `features/*`)
- Hard-code version numbers or migration counts
- Mutate evidence — only the case workspace is writable
- Use `QLabel`, `QMessageBox(...)` or `setTextFormat` directly, or hand `setHtml` a text built from data
- Create a `logging.Formatter` or call `logging.basicConfig`, or put a traceback into a log message (see "Log Text")
- Create a `FileHandler` or `RotatingFileHandler` for a log file: a handler with a `backupCount` deletes the oldest file (see "Log Text")
- Hand a file, a folder or an address to the operating system yourself (`QDesktopServices.openUrl`, `QUrl.fromLocalFile`, `QUrl.fromUserInput`, `os.startfile`): use `app.common.local_files` for a file or folder (a file is opened only if its type is one that is shown or played) and `app.common.web_links` for an address (only `http` and `https`)
- Add timestamps or randomness to `core/`
- Open a file with Pillow yourself (`Image.open`, `ImageFile.Parser`, a plugin module): use `core.image_codecs.open_picture` (see "Pictures")
- Read a file of the evidence in an extractor with `fs.read_file`, `fs.open_for_read` or `fs.open_for_stream`: use `extractors._shared.listed_file_read` (see "Reading a File of the Evidence")

---

## Architecture

### Dependency Direction (Strictly Enforced)
```
features/* → common/, services/, data/, core/
common/*   → services/, data/, core/
services/* → data/, core/
data/*     → core/
core/      → (no app dependencies)
extractors/→ core/ (never app/)
```

If two features need shared logic → move it to `common/`, `services/`, or `core/`.

### Data Access
- **UI:** `app.data.CaseDataAccess` or feature-local query mixins
- **Core/extractors:** `core.database.helpers.*` modules
- **Never:** raw SQL in `src/app/features/`

### GUI Text
Text in the GUI is plain text. Qt guesses the format of a text in a label, a message box, a tooltip, a progress dialog and in `QTextEdit.append` / `setText`, and renders a text that looks like markup. A file name, a URL or an error text from an evidence must be shown as the text it is. The rule holds for every text, so nobody has to judge where a text comes from. Use `app.common.gui_text` (under `src/extractors`: `extractors._shared.gui_text`, the same code):

- `PlainLabel` for every label. Markup on purpose: `RichLabel(markup("<b>{}</b>", value))`; the template is a string literal, `markup()` escapes the values.
- `PlainMessageBox` for a message box object.
- `plain_text(text)` for a text that is not a literal in the static `QMessageBox` functions, `setToolTip`, `QProgressDialog`, `QInputDialog`, `QTextEdit.append`.
- `@plain_tooltips` on the `data` method of every model.
- `setHtml` only with text made by `markup()`.

A character that draws nothing or changes the reading order of a name (a direction override, a control character, a line or paragraph separator, a filler, a character without width such as U+200B or U+FEFF; the list is `MARKED_CHARACTERS`) is shown as a mark such as `⟦U+202E⟧` (`shown_text`). The helpers above apply it (`plain_text`, the values of `markup`, `PlainLabel`, `PlainMessageBox`; `@plain_tooltips` also for `Qt.DisplayRole`, and it keeps the stored text under `STORED_TEXT_ROLE`). Besides:

- An item of a table, list or tree widget gets its text with `shown_item(QTableWidgetItem(), value)`; code that needs the value back reads `stored_text(item)`, not `item.text()`.
- A window title, a tab title, a combo box entry (the value as `userData`; the Browser filter of a Browser Inventory sub-tab with `self._add_browser_options(self.browser_filter, browsers)`) and a read-only `QLineEdit` take `shown_text(value)`; a read-only text box takes `shown_text(value, several_lines=True)`. An editable field keeps what the user types.
- A number in such a text is written with its type (`f"Available ({count:d})"`, `{size:,}`, `{ratio:.1f}`), so that the scan knows it is no text; a width or a precision alone takes a text too.
- A copy action, Ctrl+C and an export take the stored value (the row of the model, `stored_text()`); only a list copied as a dialog shows it (Copy List of Similar Images) takes the shown text. `install_stored_text_copy` in `main()` makes Ctrl+C in the view that has the focus copy the stored text of its cell (a `str` under `STORED_TEXT_ROLE`). A list entry put together from `shown_text()` parts gets its stored text with `item.setData(STORED_TEXT_ROLE, ...)`.
- A report template is loaded with `reports.jinja_environment.report_environment()`, which prints every text value that is not markup with the marks (a line feed, a carriage return and a tab stay). A value made markup in the template (`|safe`, `|e`, `|escape`, `|forceescape`, `|urlize`, `|xmlattr`, one of these applied through `|map`, or joined with markup by `~`, `|join` or `|replace`) is printed as it is, so do not use these on a value. A value that is not a str is printed as Jinja prints it, without marks. HTML put together in Python (the error text of a report module) takes a value with `escaped_text()`.

`tests/app/test_gui_text_is_plain.py` and `tests/app/test_gui_text_shows_marks.py` scan the source and fail on a place that does not follow the rule.

### Log Text
One record of a log is one line. A log line can hold a file name, a path, a value or an error text from an evidence, and such text must not start a line that looks like a record of its own or reach a terminal as a control character. The writers of the logs keep the rule, so a call site passes its text as it is: `core.logging.OneLineFormatter` for `processing.log`, the console, the case audit log and the evidence logs (every character that is not printable is written as an escape, a line over 10,000 characters is cut), `WorkerCallbacks.on_log` for a message of an extractor, and `app.common.log_box` for the log boxes of the GUI (a message keeps its lines; every line after the first is indented, and so is a line the box wraps).

- Log through `core.logging.get_logger`, the case or evidence logger of `core.audit_logging`, or the extractor callbacks. Do not create a formatter or a logging setup of your own.
- A log file is written by `core.logging.KeepAllRotatingFileHandler`. At a size it starts a new file; the full file gets the next free number as its ending (`processing.log.1`, then `.2`) and keeps that name. No log file is deleted, replaced or renamed a second time, and there is no setting for a number of files to keep.
- A traceback goes into a record with `exc_info=True` or `LOGGER.exception`, not into the message: the formatter writes it on indented lines. Where only the text of a traceback is at hand (an error handed over from a worker thread): `core.logging.log_traceback_text`.
- Add a message to a log box with `app.common.log_box.append_log_record`, not with `QTextEdit.append`.
- `extractors._shared.log_text.log_safe` stays for a line from which the exact text must be readable (it also escapes `\`, `<`, `>` and `&` and cuts at a short limit). `manifest.json` and the databases keep the unchanged values.

`tests/core/test_log_one_record_one_line.py` scans the source and fails on a formatter that is not a `OneLineFormatter`. `tests/core/test_log_files_are_kept.py` fails on a file handler that is not a `KeepAllRotatingFileHandler`, and on code that it finds deleting a log file or the `logs` folder or moving a log file away (the one place allowed is `core/logging.py::_keep_under_next_number`; what the scan cannot see is listed in the test). `tests/core/test_log_reaches_processing_log.py` fails on a logger that is not got from `get_logger`.

### Pictures
Pillow chooses its decoder by the content of a file, not by its name, and some of its plugins start a program (EPS starts Ghostscript). Every picture is opened with `core.image_codecs.open_picture`, which opens only the formats of `PICTURE_FORMATS` (JPEG, PNG, GIF, BMP, WebP, TIFF, ICO, and HEIF/AVIF where the plugin is registered). A file of another format raises `UnidentifiedImageError`, as an unreadable picture does. `tests/core/test_pictures_opened_with_fixed_formats.py` scans the source and fails on another way to open a file with Pillow.

### Reading a File of the Evidence
A read by path can give the content of another file: The Sleuth Kit resolves a path without regard to case and takes one entry, so two names of a folder that differ only in case (a case-sensitive folder, as WSL makes them) both give one file. A file list row has the metadata address of its file. `EvidenceFS.open_listed_for_stream` opens the entry at that address where it is proven to be the listed file (on NTFS: an allocated regular file of the listed size that has the name of the path) and reads by path where it is not. It reads the row of an alternate data stream (`name:stream`) as that stream, and a file that Windows stores compressed (WOF) decompressed, as every read method of `PyEwfTskFS` does.

- Under `src/extractors`, read every file of the evidence with `extractors._shared.listed_file_read`: `read_listed_file(fs, path, row)` for the whole content, `open_listed_file(fs, path, row)` for chunks. Do not call `fs.read_file`, `fs.open_for_read` or `fs.open_for_stream`.
- The row goes with the path: the `FileListMatch`, or the extractor's dict of the file with `**listed_row(match)` put in where the dict is made. Never pass `inode` as the address: only `FileListMatch.listed_address` says whether it may be used (a row of a file that is not deleted, which `fls` wrote, with a partition number; the rule is `core.evidence_fs.listed_metadata_address`).
- A path the extractor worked out itself (a script that an extension manifest names) or found by a search of a partition (Chromium Cache, Extensions, Storage) has no row and is read without one, by its path. The `-wal`, `-journal` and `-shm` of a database are copied with `copy_sqlite_companions`, which reads each with the row of its own path and does not take the companion of another database whose name differs only in case.
- Read the file from the file system of the partition of its row (`open_listed_partition`): the address belongs to that partition.
- The manifest entry of the file takes `record()` of the read: `read_by` (`metadata_address` or `path`) and, for a file that was stored compressed, `stored_as`.
- Times and size that are recorded for a file come from the same entry as its content: `stat_listed_file(fs, path, row)`, not `fs.stat(path)`.
- Firefox Cache with `icat` is the one read that does not go through the helper: `icat` reads by the inode of the row (#120). For the row of an alternate data stream it is given the address with the attribute (`DiscoveredFile.icat_address`), so that it reads the stream. A file that Windows stores compressed and that is not deleted is not read with `icat`, which gives zeros for it, but through the helper (#254).
- No extractor asks what kind of evidence or file system it reads: a folder evidence reads by path whatever the row says.

`tests/extractors/test_evidence_files_read_through_listed_read.py` scans `src/extractors` and fails on a read that does not go through the helper, also on `open_listed_for_stream` and `stat_listed` outside the helper and Filesystem Images. `tests/extractors/test_listed_row_reaches_the_read.py` runs every extractor and fails where the row of a file does not arrive at its read.

### Network
All downloads route through `app.services.net_download.py`. URLs sanitized before fetch. `DownloadTask` writes outcomes to per-evidence `download_audit`.

---

## Repository Layout

```
src/
  app/                     # PySide6 GUI
    main.py                # MainWindow entry
    features/<name>/       # One folder per UI tab (audit, browser_inventory,
                           #   downloads, extraction, file_list, images,
                           #   os_artifacts, reports, screenshots, settings,
                           #   tags, timeline, urls, …)
    common/                # Shared dialogs, widgets, qt_models
    services/              # Workers, net_download, thumbnailer
    data/                  # CaseDataAccess
    config/                # User settings
  core/                    # Domain logic — no Qt
    database/
      migrations/          # Case DB migrations (baseline 0001_*.sql)
      migrations_evidence/ # Evidence DB migrations (baseline 0001_*.sql)
      helpers/             # ~42 per-artifact CRUD modules
      manager.py           # DatabaseManager
    evidence_fs.py         # PyEwfTskFS, MountedFS
    audit_logging.py       # Append-only audit
    tool_registry.py       # External tool definitions
    matching/              # URL/hash/file list matching
  extractors/              # Modular, self-contained
    base.py                # BaseExtractor interface
    extractor_registry.py  # Auto-discovery
    _shared/               # Shared utilities (import core, never app)
    browser/{family}/{artifact}/   # 3-level: chromium, firefox, ie_legacy, safari, tor
    system/                # registry, jump_lists, file_list
    media/                 # filesystem_images
    carvers/               # bulk_extractor, swiftbeaver
  reports/                 # PDF generation (Jinja2 + WeasyPrint)
reference_lists/           # YAML matching lists (urllists, hashlists, filelists)
tests/                     # Mirrors src/ — app, core, extractors, gui,
                           #   integration, compat
planning/wip/              # Active work specs
docs/wiki/                 # User-facing wiki
```

---

## Data Model

- **Case DB** `{case_number}_surfsifter.sqlite` — case metadata, network audit, report sections
- **Evidence DB** `evidence_<slug>.sqlite` — per-evidence artifacts (~72 tables)
- **Schema source of truth:** `src/core/database/migrations*/0001_*.sql` — always check directly, don't memorize

Key evidence table groups: `urls`, `browser_*`, `cookies`, `bookmarks`, `session_*`, `images`, `file_list`, `tags`, `timeline`, `process_log`.

---

## Migrations (Adding One)

1. Check current highest number in `migrations/` or `migrations_evidence/`
2. Create `NNNN_descriptive_name.sql` with next sequential number
3. Idempotent SQL only: `CREATE TABLE IF NOT EXISTS`, `CREATE INDEX IF NOT EXISTS`
4. For `ALTER TABLE ADD COLUMN`: marker migration + helper function pattern (see `manager.py`)
5. Test fresh creation AND upgrade

**Never:** modify existing migrations, skip numbers, hard-code counts.

---

## Extractors (Adding One)

1. Folder: `extractors/{group}/{name}/` (groups: `browser`, `system`, `media`, `carvers`)
2. `__init__.py` exports `{Name}Extractor`; `extractor.py` implements `BaseExtractor.run_extraction()` and `run_ingestion()`
3. If new DB storage: migration → helper in `core/database/helpers/` → export in `helpers/__init__.py`
4. Ingestion runs inside the ingestion frame (`extractors/_shared/ingestion_frame.py`, put around `run_ingestion` by `BaseExtractor`): one transaction, the extractor's earlier rows of the evidence are replaced, the result says `success`, `partial`, `error` or `cancelled`. So:
   - declare the tables the ingestion writes in `ingestion_tables` (with `extraction_warnings` if it records warnings), and `ingestion_discovered_by` if it writes other names than its own into `discovered_by`;
   - a declared table numbers its rows with `AUTOINCREMENT`; a column the ingestion fills with the time of the ingestion goes into `ingestion_not_compared` (or every tag on the extractor's rows is lost at each ingestion), and so does a column that an earlier version filled with a wrong value (so that a tag on its row finds the corrected one); if the settings choose what an ingestion imports, `ingestion_tables_for(config)` returns the tables of what is imported;
   - never delete earlier rows in the extractor;
   - report what could not be ingested with `callbacks.on_error` or a `failed_files` count in the returned dict; do not swallow an error while writing;
   - a parser never ends without a row when a table, a query or a row could not be read: it raises `PartNotRead` or counts the row in `UnreadParts` (`extractors._shared.unread_parts`, with `read_rows` for a query and `column_list` for columns that not every version of a browser has; `unread_json` for a JSON file: `load_json_object`, `object_at`, `list_at`, `read_entries`, for a list of a compressed file with an `UnusableLimit`). When it warns for each line or entry of a file, its `ExtractionWarningCollector` gets `limit_per_file=WARNINGS_PER_FILE`. The extractor stores what was read, calls `unread.raise_if_nothing` and `unread.report`, gives the Browser Inventory row `unread.status` and `unread.note`, and counts the file in `failed_files`;
   - write the rows of one source file inside `extractors._shared.file_unit.file_unit`, so a file that fails is taken back as a whole;
   - inside the frame `evidence_conn.commit()` closes a unit and `rollback()` goes back to the last one; `executescript` is refused; do not open a second connection to the evidence database;
   - add a fixture in `tests/extractors/reingest_fixtures/` (`tests/extractors/test_reingest_all_extractors.py` fails without one).
5. If it copies a registry hive or an ESE database: the transaction logs are not applied, so a dirty file is reported with `extractors._shared.transaction_state`: `record_copy_state` after the copy (the state in the manifest entry), `report_read_state` before the ingestion reads the copy (outside the `file_unit`, and only for a copy that is read), and `extraction_warnings` in `ingestion_tables`. Neither changes the status of the run.
6. Optional: `ui.py` (config widget), `worker.py`
7. Tests for migration + helper + extractor

---

## Testing

```bash
# Default (the CI job `test` also leaves out `e01`)
poetry run pytest -n auto -m "not gui_offscreen and not gui_live and not slow and not compat" -q

# GUI (Qt on the offscreen platform; a marker selects in the whole tree, not only tests/gui)
QT_QPA_PLATFORM=offscreen poetry run pytest -n auto -m gui_offscreen --override-ini addopts= -q

# Specific (one file or one test: without -n)
poetry run pytest tests/path/to/test.py -v
```

**Parallel runs:** `-n auto` starts one worker process per processor core (pytest-xdist); on 16 cores the default suite takes about 2 minutes and the GUI suite under 1 minute. While working on a change, run the test files it touches; before a commit, run both suites. A test must not depend on another test or on the order of the tests, and writes only below `tmp_path`. Leave `-n` out for one file and for `--pdb`. Details (temporary files in memory, what is kept of a failed test): `tests/README.md`.

**Markers:** `gui_offscreen`, `gui_live`, `integration`, `e2e`, `slow`, `compat`, `e01`, `pyewf`.

**CI selection:** every test runs in at least one job of `.github/workflows/test.yml`, or carries a marker of the "Run by hand" list in `tests/README.md`. `scripts/check_test_selection.py` (compat job) fails otherwise. A new marker needs a job or a line on that list.

**Known issue:** PyEWF/PyTSK3 C libs have threading bugs → no CI job runs E01 tests (`e01` is on the "Run by hand" list). Mark new E01-dependent tests with `@pytest.mark.e01`.

---

## Workflow / Prompts

Don't duplicate global rules in task prompts — reference this file.

| Task | Prompt |
|------|--------|
| Implement a GitHub issue | [`prompts/implement_issue.md`](prompts/implement_issue.md) |
| Implement a non-issue task | [`prompts/implement_task.md`](prompts/implement_task.md) |
| Review uncommitted changes (full) | [`prompts/review_uncommitted.md`](prompts/review_uncommitted.md) |
| Specialist reviews | [`prompts/review_correctness.md`](prompts/review_correctness.md), [`review_forensic_safety.md`](prompts/review_forensic_safety.md), [`review_security.md`](prompts/review_security.md), [`review_architecture.md`](prompts/review_architecture.md), [`review_documentation.md`](prompts/review_documentation.md) |
| Issue completeness check | [`prompts/review_issue_completeness.md`](prompts/review_issue_completeness.md) |

---

## Pre-Commit Checklist

1. Tests pass (default and GUI command above)
2. Dependency direction respected
3. DB changes have migration **and** helper
4. UI uses `CaseDataAccess` / helpers (no raw SQL)
5. Tool invocations logged via `process_log`
6. No evidence mutation
7. Audit log entries written for relevant actions

---

## Run the App

```bash
poetry run surfsifter
```

## Key Documentation

| Document | Purpose |
|----------|---------|
| `tests/README.md` | Test organization and markers |
| `src/core/database/migrations*/0001_*.sql` | Schema source of truth |
| `src/reports/modules/MODULE_GUIDE.md` | Report module dev guide |
| `docs/wiki/` | User-facing wiki |
| `planning/wip/` | Active work items |
