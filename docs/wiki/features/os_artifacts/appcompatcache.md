# AppCompatCache (Subtab)

AppCompatCache subtab - the program files Windows recorded in its Application Compatibility Cache (ShimCache).

## Purpose
- See which program files were present on a system, also when the file is deleted since or lay on a removable drive or a network share.

## What an entry shows
- Windows looks at a program file to decide whether it needs a compatibility fix, and keeps the path of the file and its last modification time in a list in the SYSTEM hive. An entry shows that the file was present on the system (or reachable from it) at that moment.
- **An entry does not show that the program was run.** After the sources (see Layouts) Windows also adds a file that was only looked at, for example when Explorer shows its folder. On Windows 10 and 11 nothing in an entry as it is read here says whether the program ran.
- The time of an entry is the last modification time of the file. It is not a time of use and not the time the entry was made.
- The note above the table says this in short.

## Inputs
- The rows of the type `presence:shimcache` in the OS indicators table of the evidence database. Registry Reader writes them at its ingestion.
- Read is the value `AppCompatCache` of `<control set>\Control\Session Manager\AppCompatCache` (Windows XP: `…\Session Manager\AppCompatibility`) in every SYSTEM hive, in every control set of the hive (`ControlSet001`, `ControlSet002`, …). An entry that is in two control sets gives two rows.

## Columns
- **Position**: the place of the entry in the stored list, 0 first. On Windows XP the entries are in the order of the list of last use that the value holds, then the entries that list does not name. The sources describe the first entry as the one added or updated last; this was not checked on a Windows system.
- **Program Path**: the path as stored, without a drive letter put in or a name changed. On Windows 10 and 11 the entry of a packaged app has, instead of a path, seven fields separated by tab characters, among them the name of the package and the identifier of its publisher; they are shown as stored. On Windows 8.0 and 8.1 the package is a field of its own (`package` in `extra_json`).
- **File Last Modified (UTC)**: the modification time of the file, cut to the second. Empty when the stored number is 0, as for every packaged app on Windows 10 and 11.
- **Executed Flag**: `Set` or `Not set` on the layouts that keep flags (Windows Vista to 8.1, Server 2008 to 2012 R2), empty on the others. It is one bit of the flags that the sources name "executed". Microsoft does not describe it and winreg-kb marks its meaning as not confirmed: do not rest a finding on it alone, and do not read `Not set` as "not run".
- **Control Set**, **Layout** (the Windows version the format of the value belongs to, with `(32 bit)` or `(64 bit)` where the format differs by it), **Hive**, **Partition**.

## Filters and controls
- Search: keeps the rows whose program path holds the text (any case).
- Export CSV: the shown rows with the time as stored, and the key path, the two flag numbers, the file size and the package as further columns.
- The rows are in the order hive, partition, control set, position. The table cannot be sorted by a column.
- The rows cannot be tagged, have no detail dialog, are in no report module and are not in the timeline. They are also listed in [[./registry-findings|Registry Findings]] (type `presence:shimcache`) when its check box **Show Shellbags and AppCompatCache entries** is on. The Application Execution subtab and report module do not show them: an entry is no execution.

## Layouts
| Layout | Read from | Checked on |
| --- | --- | --- |
| Windows XP (32 bit) | signature `0xDEADBEEF`, entries of 552 bytes | values built for the tests |
| Server 2003 / Vista / Server 2008 | signature `0xBADC0FFE` | values built for the tests |
| Windows 7 / Server 2008 R2 | signature `0xBADC0FEE` | 32 bit: a real hive; 64 bit: values built for the tests |
| Windows 8.0 / Server 2012 | entries that start with `00ts` | values built for the tests |
| Windows 8.1 / Server 2012 R2 | entries that start with `10ts`, header of 128 bytes | values built for the tests |
| Windows 10 / 11 | entries that start with `10ts`, header of 48 or 52 bytes | real hives |

- The layouts are taken from winreg-kb (libyal), Mandiant's ShimCacheParser and Eric Zimmerman's AppCompatCacheParser; none of them is a description by Microsoft.
- Server 2003 keeps the size of the file where Vista and Server 2008 keep the flags, under the same signature. As Mandiant's parser does, the 8 bytes are read as file sizes when one entry has more than 3 in the first 4 of them, else as flags. After the sources 64-bit Windows XP has the layout of Server 2003.
- A value with another layout is reported and gives no row.

## What is reported
- Each as an error in the run log and the evidence log, with the hive, its partition and the key; the entries that could be read are stored and the ingestion ends `partial` (see [[./registry-findings|Registry Findings]] → Keys and values that cannot be read):
  - a value that is no binary data, or whose layout is not known;
  - a second value named `AppCompatCache` in the key (the first is read);
  - an entry whose path or data lies past the end of the value;
  - on Windows 8.0 and later: an entry too short for its fields, bytes after the last entry that are no entry, and an entry whose checksum does not match its data (the entry is stored, with `checksum_ok` false in `extra_json`);
  - on Server 2003 to Windows 7: a first entry that reads neither as a 32-bit nor as a 64-bit entry (no entry is read then). Bytes after the table of entries are not looked at;
  - on Windows XP a header that counts more entries than the value has room for, or a list of last use that names an entry twice or one that is not there.
- Of one value at most 20 reports about its entries are listed; one more report says how many are left out.
- A hive that gives more than 200,000 entries: reading stops there, and each value that was not read, or not read to its end, is reported. A cache holds at most 1,024 entries per control set; only a crafted hive reaches this.
- Not reported: a time of 0, a key without the value.

## What is not read
- Programs that were looked at since the last shutdown: Windows keeps the list in memory and writes the value when it shuts down. An image of a running system, or of one that was switched off without a shutdown, has the list of the shutdown before.
- The data that follows an entry of Windows 7 and later. Eric Zimmerman's parser reads a mark in it on Windows 10 and 11 as "executed"; no second source describes it, so it is not read.
- Entries in unused space of the value or of the hive, and the transaction logs of the hive (see Hives in a dirty state in [[./registry-findings|Registry Findings]]).

## More in `extra_json`
- `program_path`, `position`, `control_set`, `layout`, `entry_offset` (where the entry starts in the value), `file_modified_filetime` (the stored number), `file_modified_utc` (to the microsecond, cut and not rounded), `time_readable` and `time_unreadable_reason` (`filetime_zero`, `filetime_out_of_range`), `executed_flag`, `insert_flags`, `shim_flags`, `file_size` (Windows XP and Server 2003; on Server 2003 the entry then has no flags, see Layouts), `last_update_filetime`, `last_update_utc` and `slot` (Windows XP), `package` (Windows 8.0 and 8.1), `checksum_ok` (Windows 8.0 and later), `path_has_replacement_character` (the bytes of the path or of the package name are no valid UTF-16: what cannot be decoded is U+FFFD in the text, and an odd last byte is left out of it; `program_path_hex` and `package_hex` then hold the bytes as stored), and the last-write time of the key (`key_last_modified_utc`, `key_last_modified_filetime`).

## How it was checked
- The parser is SurfSifter's own. regipy, which reads the hives, has a ShimCache parser too; it leaves out every entry of Windows 10 and 11 whose time is 0, and does not keep the control sets apart or give a position.
- On the SYSTEM hive copies of real systems at hand when this was written (10 of Windows 10 or 11, 1 of Windows 7 with two control sets): 7,993 entries, no report, the checksum of all 7,269 entries of Windows 10 and 11 right. regipy's parser read 5,962 of these entries, each with the same path, time and flag; the 2,031 it left out are the packaged apps without a time. A third tool (dissect) read the 7,269 entries of Windows 10 and 11 with the same path and time.
- The other layouts were read only from values built for the tests after the sources above (see the table).

## Notes
- A case ingested before this version has no AppCompatCache rows. Ingest the results of Registry Reader again (**Ingest Results**, or a **Run All** that reuses the output); the extraction does not have to run again.
