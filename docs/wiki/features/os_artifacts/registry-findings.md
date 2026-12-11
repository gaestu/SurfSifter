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

## Names of keys and values
- A hive stores the name of a key or of a value either in a 1-byte form or as UTF-16. Registry Reader reads the 1-byte form as Latin-1: each byte is the character of the same number (`0xE4` is `ä`, `0xFC` is `ü`; a byte from `0x80` to `0x9F` is a control character from U+0080 to U+009F, which the tables show as a mark such as `⟦U+0080⟧`). A name in UTF-16 is read as before. The sources for this reading are the kernel source of Windows Server 2003 (Windows Research Kernel, `cmname.c`: a name is stored in the 1-byte form when none of its characters is above U+00FF, and each byte is widened back to the character of the same number) and the format description of the hive by Maxim Suhanov; it was not checked on Windows 10 or 11.
- This holds for every row built from a name: the path of every row; the program paths of UserAssist; the BAM and DAM entries; a row whose value is the name of a key (the local user accounts of the SAM hive, the keys found below `Clients\StartMenuInternet` and `Browser Helper Objects`); the Uninstall key of an installed program (`registry_key` in `extra_json`); and the value names of the Run keys, TypedURLs and WordWheelQuery in `extra_json`. A rule whose path goes through a key with such a name finds the key.
- Before this (#213), every character above U+007F of a name in the 1-byte form was stored as the replacement character U+FFFD (`Jörg` and `Jürg` both as `J�rg`), because regipy, the library that reads the hive, reads that form as ASCII. A case ingested before keeps these rows until the results of Registry Reader are ingested again (**Ingest Results**, or a **Run All** that reuses the output). The extraction does not have to run again: the ingestion reads the copies of the hives in the output folder of Registry Reader. As at every ingestion, a tag on a row that changes is removed and named in the run log and the evidence log.
- regipy hands over the name of a value, not the bytes it was read from; Registry Reader reads the key's list of value records itself and pairs each value with its record, checking that the name regipy gave and the data type are the record's. A value that cannot be paired, and every value after it in the same key, keeps regipy's reading of its name (with U+FFFD for each character above U+007F of a name in the 1-byte form); so does every value of a key whose list cannot be read. Nothing else is reported for it; the BAM and DAM rows mark it (see below).

## Values read whole
- Registry Reader reads the data of a value whole. regipy, the library that reads the hive, hands binary data over as hex text cut after 128 bytes and cuts a text after 256 characters unless it is asked for the whole value; before #219 Registry Reader did not ask for it (except for UserAssist and the BAM and DAM entries, which were right).
- What was wrong or missing before #219:
  - WordWheelQuery (Explorer search box, `user_activity:explorer_search`): the search term was stored as the hex text of its data (for example `52006500…`), cut after 128 bytes; it is now the text that was searched for.
  - RecentDocs per extension (`.jpg`, `.jpeg`, `.png`, `.gif`, `.bmp`, `.webp`): no row was made, without a message; there is now one row per document with its file name.
  - TypedURLs (`browser:typed_url`): no URL had the time of its `TypedURLsTime` value; it now has it (`timestamp_utc` in `extra_json`). A URL longer than 256 characters was cut.
  - Keys whose values are all read (Run and RunOnce, App Paths of the browsers, IE SearchScopes, Internet Settings policies): binary data longer than 128 bytes was stored cut, as hex, in the value and in `raw_value`, without a mark, and a text longer than 256 characters was cut. Binary data (`REG_BINARY`, `REG_NONE`, `REG_RESOURCE_LIST`, `REG_RESOURCE_REQUIREMENTS_LIST`) is now stored whole as hex, as before for data up to 128 bytes, and a text whole.
- A WordWheelQuery search term or a RecentDocs file name whose data is not valid UTF-16 (Windows does not check it; for example a lone surrogate) is stored with U+FFFD in place of what cannot be decoded; `extra_json` then has `text_not_valid_utf16` true and, as hex, the data of the value as stored (`search_term_hex`) or the stored bytes of the file name (`filename_hex`). A search term whose data has an odd number of bytes is stored without its last byte and marked the same way.
- A case ingested before keeps these rows until the results of Registry Reader are ingested again (**Ingest Results**, or a **Run All** that reuses the output). The extraction does not have to run again: the ingestion reads the copies of the hives in the output folder of Registry Reader. As at every ingestion, a tag on a row that changes is removed and named in the run log and the evidence log.

## BAM and DAM entries
- Registry Reader reads the BAM and DAM keys of a SYSTEM hive: `Services\bam\State\UserSettings\<SID>` and `Services\bam\UserSettings\<SID>`, and the same below `dam`. It reads them in every control set of the hive (`ControlSet001`, `ControlSet002`, …); the other SYSTEM findings are read from `ControlSet001` only.
- Each entry is one row of the type `execution:bam` or `execution:dam`. The path of the row names the control set, the SID and the entry, so an entry in two control sets gives two rows.
- The value is the name of the entry (for example a `\Device\HarddiskVolume…` path; see above for the letters of a name, below for U+FFFD), without a drive letter put in. When the time stored at the start of the entry's data can be read, it follows in UTC, cut to the second, as `(last: 2024-07-29 22:09:26)`. plaso calls this time the last run time (`last_run_time`); Eric Zimmerman's BamDam plugin names it `ExecutionTime` and describes itself as extracting last run times; winreg-kb calls it the execution time.
- A row has `name_has_replacement_character` true in `extra_json` when the name of its entry or its key path holds the replacement character U+FFFD: a name stored as UTF-16 that cannot be decoded, a name that holds U+FFFD as it is stored, or a value name that keeps regipy's reading because it could not be paired with its record (see above; two names that differ only in characters above U+007F then appear as the same name in the path and the value of their rows). A name in the 1-byte form that is read from its record has no U+FFFD and does not set it.
- The SID is stored as it is, in the path and in `extra_json` (`sid`); it is not resolved to a user name.
- The values `Version` and `SequenceNumber` and the unnamed default value are left out (a value named `(default)` too, since regipy gives the unnamed value that name). Every other value that regipy can read is an entry. When regipy hands over fewer values of a key than the key has (it stops at a value record it cannot read, and skips without a message in the logs of SurfSifter a value whose large data it cannot read or whose data type is 0x200000), or a value cannot be processed, the entries that could be read are stored, the run log gets an error that names the key and the hive and either how many of the key's values could be read or which value could not be processed, and the ingestion ends `partial`. A list of subkeys on the way to the SID keys that cannot be read is not reported: the keys below it are then missing without a message in the run log.
- An entry whose time cannot be read (a value that is not of the type `REG_BINARY`, whose data is then not read as a time; data shorter than 8 bytes; a time of 0 or after the year 9999) is listed without a time. A row without `(last: …)` in its value is an entry whose time could not be read.
- More about each entry is in the `extra_json` column of the `os_indicators` table of the evidence database (`sid`, `time_readable`, `time_unreadable_reason`, `value_type`, `name_has_replacement_character`; `filetime` holds the stored number and `last_run_utc` the time to the microsecond, cut and not rounded); the Registry Findings table and its CSV export do not show it.
- The Application Execution subtab, the Application Execution report module and the Execution History of the System Summary report module do not show BAM and DAM rows.
- The parser was checked against a hive made for the tests with hivex and against key objects built in the tests, not against a hive of a real Windows system.

## Notes
- Indicator coverage depends on available registry artifacts.
- The **Partition** column is the partition the hive or plist was read from. Registry Reader reads the hives of every partition, so an image with two Windows installations has two sets of findings. The column is empty for findings ingested before the partition was recorded. The CSV export has the partition as its last column.
