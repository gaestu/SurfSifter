# Installed Applications (Report Module)

Displays installed applications discovered from OS artifacts.

## Purpose
- Provide a report-ready list of software installed on the evidence system.
- Filter by tags to highlight forensically relevant applications.

## Inputs
- OS indicator records from registry extraction (installed software entries).
- Tags applied to installed application entries.

## Filters and controls
- Section Title: Custom heading text.
- Limit: Maximum number of entries (25/50/100/250/Unlimited).
- Tags: Filter by tag (All, Any Tag, or a specific tag).
- Show Publisher: Toggle publisher column visibility.
- Show Version: Toggle version column.
- Show Install Date: Toggle install date column.
- Show Size: Toggle size column.
- Show Filter Info: Display selected filters below the table.

## Output
- Table of installed applications with name, publisher, version, install date, and size.
- The column **Install Date (local date)** / **Installationsdatum (Ortsdatum)** shows the `InstallDate` of the Uninstall key, a date that the installer writes in the local date of the system, not in UTC.

## Notes
- Requires registry extraction to have run on the evidence.
- When the listed applications come from more than one partition, the table gets a first column "Partition" and lists them partition by partition, in the usual order inside each; the same application on two partitions appears twice. Findings without a recorded partition are listed last, as "Not recorded". The limit still picks the first entries by name across all partitions. With applications of one partition the table is as before.
- Windows-only; if registry artifacts are not present, the module will be empty.
