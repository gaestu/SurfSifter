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
- Warnings: View extraction warnings collected during extraction.
- Download Audit: View final download outcomes (success/failed/blocked/cancelled/error).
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
- Log files: no log file is deleted. The log of an evidence, the case audit log and the application log start a new file at a size (100 MB, 50 MB and 50 MB; `evidence_log_max_mb`, `case_log_max_mb` and `app_log_max_mb` in `config.yml`). The full file is kept under the next free number (`logs/evidence_<id>.log.1`, then `.2`, and so on) and keeps that name, so a higher number is a later file and the file without a number is the current one. Versions up to 0.5.0-beta kept at most 5 full files per log (10 for the application log), deleted the oldest one, and numbered the other way around (`.1` was the newest); such files stay as they are and the new numbers go on after the highest one. The time at the start of each line tells the order. If a full file cannot be renamed, the log continues in the same file and the application log has a warning (`Could not start a new file for the log ...`). The **Logs** subtab loads its lines from the current file only. **Export Case** with **Audit logs** includes every file of the case audit log and of the evidence logs; **Remove Evidence** deletes the log files of the evidence it removes.
- This tab is added as a per-evidence subtab showing forensic audit data.
