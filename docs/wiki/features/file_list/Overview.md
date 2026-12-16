# File List (Tab)

File List Tab - UI for viewing and managing file list entries.

![alt text](image.png)

## Purpose
- Review file system entries extracted from evidence.
- Filter, tag, and match files against reference lists.

## When to use
- When you need to triage large file inventories by type, size, or path.
- When you want to tag or match files against known lists.

## Data sources
- Evidence database file_list table plus tag and match tables.
- The file list is generated from an E01 image with SleuthKit `fls` (automatically when the image is added, or with the **File List** extractor). It covers every partition that `fls` can read. A run in which `fls` failed on a partition ends `partial`; the File List row in the Extraction tab shows how many partitions are in the file list (see Extractors → System → File List). The file list of directory evidence (a folder) is made by a walk of the folder: it has no deleted files, no partition numbers and no inodes, and file times only when the folder was added with the statement that its times are the original times (the accessed time only for a folder on a read-only file system) (see Evidence and Cases → Adding a folder).
- Cases created with an earlier version can contain a file list imported from a CSV (FTK, EnCase). These rows are still shown; a CSV can no longer be imported.

## Key controls
- Filters: extension, size, deleted status, matches, tags, search and exclude. All filters combine.
- **Search** shows files whose name or path contains the text. **Exclude** hides files whose name or path contains the text, for example `WinSxS`. Both are literal: ASCII letter case is ignored, and `%`, `_` and `\` match as themselves (not as wildcards). Leading and trailing spaces are ignored. Both apply when you press Enter or **Search**; changing a dropdown also applies them. Search `.dll` with Exclude `WinSxS` shows DLLs outside `WinSxS`.
- **Tags** dropdown: **All**, **Any Tag** (files with at least one tag), **Untagged** (files whose Tags cell is empty), then the tag names. Any Tag and Untagged together cover all files. A tag that is itself named `Untagged` or `any` is listed separately and filters as a normal tag.
- The dropdowns keep their selection when their lists reload (after tagging or matching). While a list is loading or failed to load, the selected filter stays applied.
- Actions: Match Against Reference Lists, Export CSV, Tag Selected.
- Right-click on selected rows → **Export … file(s) from evidence…** copies the selected files out of the evidence into a folder you choose (only when the image or folder of the evidence can be reached). Each file is read from the partition of its row, by the metadata address of the row where that is possible (see Workflow and Behavior → Partitions): two names that differ only in upper and lower case give two files, each with its own content, and the row of an alternate data stream (`name:stream`) gives the content of the stream. A file that Windows stores compressed (WOF) is written decompressed, as Windows gives it. The `process_log` row of the export has the number of files read by metadata address and by path, and the files written decompressed.
- Pagination controls for large datasets.

## Outputs
- CSV export of the current filtered file list (the loaded rows).
- Files copied out of the evidence, in the folder chosen for the export.
- Tag and match results stored in the case database.

## Subtabs
- None

## Notes
- Matching runs in the background; large lists may take time to process.
- Each list is committed to the database when its matching is done. **Cancel** in its progress dialog (or closing the dialog) stops the matching at the next of these points: before a list, after every 100 entries of the file list it has compared, and after the last entry of a list, before that list is committed. The matches of the lists it finished stay; those of the list it was matching when it stopped are not written. A **Cancel** that comes after the last of these points of its last list does not stop the matching: it ends normally, all its matches are written, and its result is shown and the file list refreshed as after a normal end, or, when it fails, its error is shown; nothing is shown when the evidence tab was shut down in the meantime (closing the window or the evidence tab, **Remove Evidence** once it has closed the evidence tab, and **Open Case**, **Create Case** or **Import Case** once they have stopped the evidence tabs, also when the change of case is refused after that). A matching that has not stopped 1 second after **Cancel** goes on in the background until it ends; a change of case and **Remove Evidence** wait for it up to 10 seconds and are refused when it has not ended by then.
- **Match Against Reference Lists** compares file names with the file lists from the settings (wildcards or regular expressions). Hash lists are not offered here: `fls` computes no hashes, so a generated file list has none. Hash lists are used for images (Images tab → Check Known Hashes).
- Lists can be uploaded over settings - see the docs
