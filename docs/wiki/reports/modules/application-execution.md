# Application Execution (Report Module)

Displays Windows application execution artifacts from UserAssist registry data.

## Purpose
- Show which applications were executed, with run counts and focus time.
- Provide evidence of user activity based on registry-level execution tracking.

## Inputs
- OS indicator records from registry extraction (UserAssist hive entries).
- Tags applied to application execution entries.

## Filters and controls
- Section Title and Description: Custom heading and explanatory text.
- Show Default Description: Toggle descriptive text for non-technical readers.
- Tags: Filter by tag (All, Any Tag, or a specific tag).
- Show Run Count: Toggle run count column.
- Show Focus Time: Toggle focus time column.
- Show Focus Count: Toggle focus count column.
- Show Source: Toggle source hive column.

## Output
- Table of application execution records with application path, last run time, run count, focus time, focus count, and source hive.
- The column **Last Run (UTC)** is in UTC. A focus time of 0 is shown as `0s` (the program ran and never had the focus); a missing focus time as "—".

## Notes
- Windows-only; requires registry extraction with UserAssist data.
- When the listed records come from more than one partition, the table gets a first column "Partition" and lists them partition by partition; the same program on two partitions appears twice. Records without a recorded partition are listed last, as "Not recorded". With records of one partition the table is as before.
- UserAssist data is stored in NTUSER.DAT hives and tracks GUI application execution.
