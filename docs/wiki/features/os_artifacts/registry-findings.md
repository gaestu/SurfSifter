# Registry Findings (Subtab)

Registry Findings subtab - extracted registry indicators.

## Purpose
- Review OS registry indicators linked to browser activity.
- Filter by indicator type to narrow findings.

## Inputs
- OS indicators table in the evidence database.

## Filters and controls
- Filter: indicator type.
- Export CSV button.
- Table view with sortable columns.

## Outputs
- CSV export of the current registry findings view.

## BAM and DAM entries
- Registry Reader reads the BAM and DAM keys of a SYSTEM hive: `Services\bam\State\UserSettings\<SID>` and `Services\bam\UserSettings\<SID>`, and the same below `dam`. It reads them in every control set of the hive (`ControlSet001`, `ControlSet002`, …); the other SYSTEM findings are read from `ControlSet001` only.
- Each entry is one row of the type `execution:bam` or `execution:dam`. The path of the row names the control set, the SID and the entry, so an entry in two control sets gives two rows.
- The value is the name of the entry as regipy hands it over (for example a `\Device\HarddiskVolume…` path; see below for characters above U+007F), without a drive letter put in. When the time stored at the start of the entry's data can be read, it follows in UTC, cut to the second, as `(last: 2024-07-29 22:09:26)`. plaso calls this time the last run time (`last_run_time`); Eric Zimmerman's BamDam plugin names it `ExecutionTime` and describes itself as extracting last run times; winreg-kb calls it the execution time.
- A character from U+0080 to U+00FF in a name that the hive stores in its 1-byte form arrives from regipy, the library that reads the hive, as the replacement character U+FFFD; such a row has `name_has_replacement_character` true in `extra_json`, and two names that differ only in such a character appear as the same name in the path and the value of their rows.
- The SID is stored as it is, in the path and in `extra_json` (`sid`); it is not resolved to a user name.
- The values `Version` and `SequenceNumber` and the unnamed default value are left out (a value named `(default)` too, since regipy gives the unnamed value that name). Every other value that regipy can read is an entry. When regipy hands over fewer values of a key than the key has (it stops at a value record it cannot read, and skips without a message in the logs of SurfSifter a value whose large data it cannot read or whose data type is 0x200000), or a value cannot be processed, the entries that could be read are stored, the run log gets an error that names the key and the hive and either how many of the key's values could be read or which value could not be processed, and the ingestion ends `partial`. A list of subkeys on the way to the SID keys that cannot be read is not reported: the keys below it are then missing without a message in the run log.
- An entry whose time cannot be read (a value that is not of the type `REG_BINARY`, whose data is then not read as a time; data shorter than 8 bytes; a time of 0 or after the year 9999) is listed without a time. A row without `(last: …)` in its value is an entry whose time could not be read.
- More about each entry is in the `extra_json` column of the `os_indicators` table of the evidence database (`sid`, `time_readable`, `time_unreadable_reason`, `value_type`, `name_has_replacement_character`; `filetime` holds the stored number and `last_run_utc` the time to the microsecond, cut and not rounded); the Registry Findings table and its CSV export do not show it.
- The Application Execution subtab, the Application Execution report module and the Execution History of the System Summary report module do not show BAM and DAM rows.
- The parser was checked against a hive made for the tests with hivex and against key objects built in the tests, not against a hive of a real Windows system.

## Notes
- Indicator coverage depends on available registry artifacts.
- The **Partition** column is the partition the hive or plist was read from. Registry Reader reads the hives of every partition, so an image with two Windows installations has two sets of findings. The column is empty for findings ingested before the partition was recorded. The CSV export has the partition as its last column.
