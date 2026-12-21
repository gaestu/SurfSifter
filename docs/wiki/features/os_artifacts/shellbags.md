# Shellbags (Subtab)

Shellbags subtab - the folders the Windows shell showed, per user profile.

## Purpose
- See which folders (and other items of the shell: drives, network places, Control Panel pages, a ZIP file opened as a folder) were shown through the Windows shell in a user profile, also when the folder no longer exists or lay on a drive that is not part of the evidence.

## What an entry shows
- The Windows shell keeps a key per folder it showed, below the key of the folder that holds it (`BagMRU`). An entry shows one of these for this user profile: the folder was shown in an Explorer window; the folder was shown in the Open or Save dialog of a program (the forensic literature reports this; it was not checked on a Windows system for this page); or the folder lies on the path to such a folder, since a folder that was opened by its path gets its parent folders as entries too. Which of the three it was, the entry does not say.
- It does not show which files in the folder were opened, and it does not show who sat at the computer.
- An entry stays when its folder is deleted, renamed or on a drive that was removed. That a folder has no entry does not show that it was never opened: entries can be removed, by Windows and by cleaning programs.
- The note above the table says this in short.

## Inputs
- The rows of the type `shellbag:folder_access` in the OS indicators table of the evidence database. Registry Reader writes them at its ingestion.
- Read are, in every `NTUSER.DAT`: `Software\Microsoft\Windows\Shell\BagMRU` and `Software\Microsoft\Windows\ShellNoRoam\BagMRU` (Windows XP keeps its entries there). In every `UsrClass.dat`: `Local Settings\Software\Microsoft\Windows\Shell\BagMRU` and `…\ShellNoRoam\BagMRU`, and the same two below `Wow6432Node`. Windows Vista and later keep their entries in `UsrClass.dat`.
- The hives are found through the file list on every partition, as all hives of Registry Reader.

## Columns
- **Folder Path**: the names of the entries from the desktop down, joined with `\` (for example `My Computer\C:\Users`). The path is built from the entries of the hive; it is not a path that was looked up in the evidence.
- **Item Type**: the kind of the item (`Directory`, `Volume`, `Root Folder`, `Network Location`, `Control Panel Category`, `Control Panel Item`, `Users Property View`, `unknown`).
- **Key Last Written (UTC)**: when Windows last wrote the entry's own key. The key is written when it is made (the entry is first written), when a folder below it gets an entry and when its list of last used folders or its view settings number changes. Empty for an entry that has no key of its own.
- **Parent Key Last Written (UTC)**: when Windows last wrote the key that holds the entry. For the entry at MRU position 0 this is about the time this folder was last opened below its parent. For the other entries of the same parent it is not their time.
- **MRU Position**: the place of the entry in the list of its parent (`MRUListEx`), 0 for the one used last. Empty when the parent has no list or does not name the entry.
- **Item Modified / Created / Accessed (UTC)**: the times of the folder as the entry keeps them from the moment it was written. They are stored in UTC to 2 seconds. A stored time of 0 is shown empty, and so is a time that cannot be read as a date (this is reported, see below; the stored numbers are in `extra_json`). Drives and most special items keep no times.
- **Hive**, **Partition**: the hive the entry was read from and its partition.
- Neither key time is by itself the time a folder was opened. Read them together with the MRU position.
- The times are shown cut to the second. The CSV export has them as stored.

## Filters and controls
- Search: keeps the rows whose folder path holds the text (any case).
- Export CSV: the shown rows, with the key path, the value name and the `NodeSlot` number as further columns.
- The rows keep the order in which they are stored: hive by hive, each folder followed by the folders below it. The table cannot be sorted by a column.
- The rows cannot be tagged, have no detail dialog, are in no report module and are not in the timeline. They are also listed in [[./registry-findings|Registry Findings]] (type `shellbag:folder_access`) when its check box **Show Shellbags and AppCompatCache entries** is on.

## Rows with a mark instead of a name
- `<UNREADABLE>`: the value of the entry could not be read as a shell item. The row is kept so that the entries below it keep their place; the first 64 bytes of the value are in `extra_json` (`raw_value`). It is reported (see below).
- `<UNKNOWN: 0x..>`: the item was read, and it has no name that could be read. The number is the class type of the item. `item_named` is false in `extra_json`. It is not reported when the item has a kind the library gives no name for, and it is reported when reading the name failed (`item_notes` then says why).
- `<NO ITEM>`: the value holds no shell item (only the end mark).
- `<NO VALUE>`: a numbered key that has no value in its parent. The entries below it are read.
- Item Type is empty for `<UNREADABLE>`, `<NO ITEM>` and `<NO VALUE>`.

## What is reported
- Reported as errors in the run log and the evidence log, with the hive, its partition and the key; the entries that could be read are stored, and the ingestion ends `partial` (see [[./registry-findings|Registry Findings]] → Keys and values that cannot be read):
  - a value that cannot be read as shell items;
  - an item of which a part could not be read (its name, its kind, one of its times); the row holds what could be read, and `item_notes` in `extra_json` says what could not;
  - an `MRUListEx` that is no binary data (its entries then have no MRU position) and a `NodeSlot` that is no number;
  - a second value or a second subkey of one name in a key (the first is read);
  - a list of values or of subkeys that cannot be read in full, and a tree of keys deeper than 512 keys;
  - a key whose list of subkeys or of values is that of a key already read. A sound hive has no such key; in a crafted or damaged hive it would list the same entries again and again. The entry keeps its row, and nothing below it is listed a second time;
  - a BagMRU key with more than 200,000 entries: reading stops there.
- When the libraries that decode the shell items (libfwsi, libfwps) are missing, no row is made and each BagMRU key is reported.
- Not reported: an entry without a key of its own (`key_present` false in `extra_json`), a numbered key without a value, an item of a kind without a name, an item time of 0.

## What is not read
- The keys below `Bags` (the view settings of a folder: window size, sort order, icon view). `NodeSlot` in `extra_json` is the number of the `Bags` key of an entry.
- Keys and values that were deleted and still lie in unused space of the hive.
- The transaction logs of a hive: an entry that was written shortly before the image was taken can be missing (see Hives in a dirty state in [[./registry-findings|Registry Findings]]).
- Names an item stores in a 1-byte form are read as Windows-1252.

## More in `extra_json`
- `bag_root` (the BagMRU key), `bag_key_path`, `value_name`, `mru_position`, `node_slot`, `key_present`, `value_present`, both key times also as the stored number (`key_last_modified_filetime`, `parent_key_last_modified_filetime`), the three item times, each also as the stored number (`item_modified_fat`, `item_created_fat`, `item_accessed_fat`: the 4 bytes of the FAT date and time as one number, as libfwsi hands it over), `segment`, `shell_type`, `item_class`, `class_type`, `item_named`, `parsing_path` and `location_description` where the item has them, `item_index` and `items_in_value` (Explorer writes one item per value; a value with several gives a row each), `item_readable` with `item_unreadable_reason`, `item_notes` (what of the item could not be read), `data_length`, `data_inline`, `raw_value` (at most the first 64 bytes of the value as hex) and `raw_value_truncated`.

## How it was checked
- The shell items are decoded by libfwsi (libyal) through the code of regipy's shellbags plugin. The walk of the keys is SurfSifter's own: regipy's plugin stops a hive at the first item it cannot read, and gives an entry the time and the `NodeSlot` of the parent key as its own.
- On the user hive copies of real systems at hand when this was written (13 `UsrClass.dat`, 28 `NTUSER.DAT`, all of Windows 10 or 11): 431 rows, all from `UsrClass.dat`, no report. A second tool (dissect) read the same hives: the same 431 entries with the same key time, parent key time, MRU position, `NodeSlot` and data length, and for all 204 folder entries the same name and the same three times.
- The `ShellNoRoam` keys (Windows XP), the keys below `Wow6432Node` and the keys of an `NTUSER.DAT` were read only from a hive made for the tests.

## Notes
- A case ingested before this version has no shellbag rows. Ingest the results of Registry Reader again (**Ingest Results**, or a **Run All** that reuses the output); the extraction does not have to run again, since it copied `UsrClass.dat` before too.
