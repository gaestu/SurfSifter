# Extraction (Tab)

![alt text](image-1.png)

## Purpose

- Modular extractor architecture with registry-based UI generation.
- Each extractor is a self-contained module with its own configuration UI, execution logic, ingestion logic, and status reporting.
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
- Status widgets showing run state and last results.

## When output is reused

Each extractor writes its output to its own folder of the evidence, with a `manifest.json` that records how the run ended (`status`).

- **Run All** and the case-wide run do not extract again when the folder holds the output of an earlier run: they reuse it and ingest it. This holds for every run that did not end `error` or `cancelled` (for example `ok`, `partial` or `skipped`). Extractors that keep one folder per run (Chromium Cache, Firefox Cache, and Safari Cache, Extensions, Favicons, Reading List and Top Sites) and File List are extracted again by every run, as before.
- The output of a run that ended `error` (for example "Run file_list extraction first", or a failed file list query) or `cancelled` is never reused. **Run All** and the case-wide run delete it and run the extractor again; the run log and the evidence log say `Output of the last run was not reused (status: …, run_id: …, N files)`. If the folder cannot be deleted (for example a file is locked), the extractor is not run and ends with "The output of the last run could not be deleted: …".
- **Run Extraction** asks before it overwrites output that would be reused. The output of a run that ended `error` or `cancelled` is deleted without asking, so that no file of that run remains next to the new run's files; the evidence log records the deletion. A folder without `manifest.json` is left as it is: Chromium Cache resumes an interrupted run from its `manifest.partial.json`.
- **Ingest Results** refuses the output of a run that ended `error` or `cancelled`: "The last extraction of … ended with status '…'. Run the extraction again.", followed by the reason from the notes of `manifest.json` (for example `Reason: File list discovery for … failed (database error): database is locked`). **Run All** skips its ingestion with the same message, without the reason.

## Outputs

- Status reporting
- Extracted files written to the case folder.
- Ingested artifacts stored in the case database.

## Subtabs

- None

## Notes

- Modular extractor architecture with registry-based UI generation.
