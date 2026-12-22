# Audit (Tab)

Audit Tab - forensic audit data with subtabs.

## Purpose
- Audit Tab - forensic audit data with subtabs.
- This tab is added as a per-evidence subtab showing forensic audit data.

## When to use
- When you need to review extractor outputs and run health.
- When auditing what was extracted or diagnosing failures.
- When you need a trace of investigator-initiated download requests and outcomes.

## Data sources
- Evidence database tables:
  - `extracted_files`
  - `extraction_warnings`
  - `download_audit`
  - extractor statistics/process logs

## Key controls
- Subtab-specific filters and pagination (Extraction).
- Outcome filter/search/pagination (Download Audit).
- Summary cards of extractor runs (Statistics).

## Outputs
- Extraction: View all files extracted by any extractor (extracted_files table)
- Warnings: View extraction warnings collected during extraction. A row of the type `transaction_log_not_applied` names a registry hive or an ESE database that was read in a dirty state: its last changes are only in its transaction logs, which are not applied (see Registry hives and ESE databases in a dirty state in the [[features/extraction/Overview|Extraction overview]]).
- Download Audit: View final download outcomes (success/failed/blocked/cancelled/error). The **TLS** column says whether the run verified TLS certificates: `verified`, `not verified` (started with **Do not verify TLS certificates**), or `–` for a row written before this was recorded. It is the setting of the run: a download from an `http://` address (no certificate), or one redirected to one, is also `verified` in a run that verifies (see Certificates in the [[features/downloads/Overview|Downloads overview]]). A download whose certificate could not be verified has the outcome `error`, a reason that starts with `TLS certificate not verified:`, and `verified` in the TLS column (the run verified). The tooltip of the column header says the same.
- Statistics: View extractor run statistics (summary cards)
- Logs: View persisted and current evidence logs.

## Subtabs
- [[./extraction|Extraction]] - View all files extracted by any extractor (extracted_files table)
- Warnings - View extraction warnings.
- Download Audit - View investigator download audit rows.
- [[./statistics|Statistics]] - View extractor run statistics (summary cards)
- Logs - View per-evidence logs.

## Notes
- v1.13.0: Initial implementation with Extraction subtab.
- v1.13.0: Added Statistics subtab (moved from standalone tab).
- v2.5.0: Added Warnings subtab.
- v2.7.0: Added Logs subtab.
- v2.8.0: Added Download Audit subtab.
- Log lines: one record is one line, in the log of an evidence (`logs/evidence_<id>.log`), in the case audit log (`case_audit.log`) and in the application log (`processing.log`). A name, a path or an error text can hold characters that are not printable (a line break, a control character, a Unicode separator or format character such as a direction mark); each of them is written as an escape (`\n`, `\x1b`, `\u202e`). A backslash of the text itself is written as it is, so `\n` in a line can also be those two characters. The lines of a traceback follow their record and are indented by four spaces. A line that starts at the left margin with a time is therefore always the start of a record. A line of more than 10,000 characters is cut and ends with `... [N more characters]`; of a traceback of more than about 100,000 characters the last lines are left out, and a last line says how many (`... [N more lines]`). In the **Logs** subtab a message of several lines (for example the counts of an ingestion) keeps its lines; every line after the first is indented, and so is the rest of a line that is too long for the box. `manifest.json` and the database tables keep the values unchanged.
- Log files: no log file is deleted. The log of an evidence, the case audit log and the application log start a new file at a size (100 MB, 50 MB and 50 MB; `evidence_log_max_mb`, `case_log_max_mb` and `app_log_max_mb` in `config.yml`). The full file is kept under the next free number (`logs/evidence_<id>.log.1`, then `.2`, and so on) and keeps that name, so a higher number is a later file and the file without a number is the current one. Versions up to 0.5.0-beta kept at most 5 full files per log (10 for the application log), deleted the oldest one, and numbered the other way around (`.1` was the newest); such files stay as they are and the new numbers go on after the highest one. The time at the start of each line tells the order. If a full file cannot be renamed, the log continues in the same file and the application log has a warning (`Could not start a new file for the log ...`). The **Logs** subtab loads its lines from the current file only. **Export Case** with **Audit logs** includes every file of the case audit log and of the evidence logs, also those of an evidence that was removed. **Remove Evidence** keeps the log files of the evidence it removes (see Removed evidence); versions up to 0.5.0-beta deleted them.
- Opened address: **Open in Sandbox Viewer**, **Open with Firejail** and **Open External** of the Sandbox Viewer write `Sandbox URL open: method=<method>, browser=<browser>, evidence_id=<id>, url=<address>` to the case audit log at the level INFO (`sandbox` / `url_opened` in the `case_audit_log` table, with the values in `details_json`) and to `processing.log`; a start inside Firejail adds `firejail=<path>`, a Firefox start `firefox_system_trust=...`, both before `url`. See [[general/Settings|Settings]] → Sandbox → What is recorded.
- Relinked image: **Relink Image** (see [[general/evidence-and-cases|Evidence and Cases]] → Moving an image) writes `Evidence image relinked: <name> (id=<id>, from <old path> to <new path>); <comparisons>` to the case audit log at the level INFO (`evidence` / `relinked` in the `case_audit_log` table, with the comparisons, the computed hashes and the image record the evidence had before as `old_ewf_info_json`), and `Evidence image relinked from <old path> to <new path>; <comparisons>` to the evidence log. A refused relink, a cancelled check and a check that could not read the image write `Evidence image not relinked: <name> (id=<id>, path <path>, selected <image>): <reason>` (case audit log, `relink_refused`) and `Evidence image not relinked (path <path>, selected <image>): <reason>` (evidence log), both at the level WARNING. `<comparisons>` lists what differs, what is the same, what was not compared and why, and the computed MD5 and SHA-1.
- Removed evidence: **Remove Evidence** deletes the evidence folder (`evidences/<name>/`, with the evidence database and the extracted files) and the row of the evidence in the case database, and keeps its log files (`logs/evidence_<id>.log` and the full files beside it). The log of the evidence gets a last line and is closed: `Evidence removed from the case: <name> (id=<id>, path=<image or folder>). Its folder evidences/<name> was deleted; the log files of the evidence are kept and this is their last line.` (`was not there` when the folder did not exist). A run of an extractor that is still ending after the removal writes nothing more to it. The case audit log has `Evidence removed: <name> (id=<id>); log files kept: logs/evidence_<id>.log.1, logs/evidence_<id>.log`, the full files first and the current file last. When deleting the folder fails, the evidence stays in the case and its folder may be partly deleted; when deleting the row fails, the folder is already deleted (if there was one) and the evidence stays in the case without it. In both cases its log gets a warning instead of the last line, naming the step and what was already deleted, for example `Removal of the evidence failed while deleting its record in the case database (OperationalError: database is locked). Its folder evidences/<name> was deleted; the evidence is still in the case without it.` **Remove Evidence** again ends the log as above (`was not there` when the first attempt had deleted the folder). If the last line cannot be written (the disk is full, the log file is read-only, or the evidence has no log file yet and the `logs` folder cannot be written to), the removal is still done, `processing.log` has a warning, the case audit line has no list of files, and the log can end with a cut line. The case audit log has a line for a failed removal too, for example `Removal of evidence failed: <name> (id=<id>), while deleting its record in the case database (OperationalError: database is locked). Its folder evidences/<name> was deleted; the evidence is still in the case without it.` Before it deletes anything, **Remove Evidence** closes the tab of the evidence, waits for background work that may still read it, and closes every connection of the application to its database; from then on the evidence is refused for the rest of the session, so a run that is still ending cannot make its folder or database again. It does not start while the evidence is being extracted or ingested: **Evidence Not Removed** says so, and nothing is changed. If other background work of the case does not end within 10 seconds, it stops with **Evidence Not Removed** and deletes nothing; the tab of the evidence is closed then (close and open the case to get it back). An evidence whose name gives no folder name (`___`, which versions up to 0.5.0-beta could write) has no folder: its row is deleted and its log ends with `It had no evidence folder (its name gives no folder name)`. The id of an evidence is not given to another evidence, also after a removal, so an evidence added later has a log file of its own. The name and the path are written as under Log lines.
- This tab is added as a per-evidence subtab showing forensic audit data.
