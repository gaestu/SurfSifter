# Evidence and Cases

## Supported evidence formats
- **E01/EWF disk images** (including multi-part images), added with **Add Evidence**
- **Multi-partition** evidence is supported with automatic segment detection
- **Folders** (directory evidence), for example a mounted image or a logical copy, added with **Add Folder**

## Evidence handling
- Evidence is accessed via a read-only filesystem abstraction.
- Source images are never modified. A folder is only read: SurfSifter writes nothing to it. On a folder that is not mounted read-only, the operating system can update the access times of the folders and files that are read (when the file list is made and when an extractor copies a file). A read-only mount prevents that.

## Adding an image
**Add Evidence** names an image after its file, without the extension (`suspect.E01` gives `suspect`). The name also gives the name of the evidence's folder in the case, which holds the evidence database and the output of the extractors: `evidences/<name>/`, with the name in lower case, every character other than a-z and 0-9 as a dash, several dashes in a row as one and no dash at either end, and with `ev-` in front when the result starts with a digit (`4Dell Latitude CPi` gives `evidences/ev-4dell-latitude-cpi/`). A new evidence cannot get a name that gives the folder name of an evidence the case has.

When the case already has an evidence whose name gives that folder name (for example a second `suspect.E01` from another disk, or the names `PC_A` and `pc-a`), or when the image is already an evidence of the case (the same path, or the same file reached by another path while the path of the earlier evidence can still be reached; an image whose earlier path is gone, for example a disk that is mounted elsewhere now, is recognised only by its name), the **Evidence Name** dialog asks for the name of the evidence:

- It proposes a free name: the name with a number (`suspect_2`, or `suspect_3` when `suspect_2` is taken), or the name itself for an image that is already in the case under another name. You can change it.
- A name that gives the folder name of an evidence of the case is refused with the reason. So are the other names that **Add Folder** refuses (see below).
- For an image that is already an evidence of the case, the dialog says so and names that evidence; **Add Image** adds it again as another evidence.
- **Cancel** skips the image; the other selected images are still added.

A file name without a letter or digit from a-z and 0-9 (`___.E01`, or `диск.E01`, whose letters are not a-z) gives no folder name. For such an image the dialog says so (for an image that is already an evidence of the case it says that instead) and shows the file name as it is, with the reason below it; **Add Image** stays disabled until a usable name is typed. Versions up to 0.5.0-beta added such an image under its file name; building its tab then failed with "Evidence Tab Failed", and the evidence could not be used, because no folder can be named after it.

An image added under another name than its file name has a tab with that name. The name is checked again when the evidence is written to the case database, so no way of adding an evidence can give two evidences one folder.

### Partitions of an image
When an image is added, SurfSifter detects its partitions. The **Overview** tab of the evidence shows them under **Disk & Partitions**: a bar that shows the partitions by size (a partition whose size is recorded as 0 has no block in it), a table with number, size, type, offset and encryption of each partition, and a second table with the columns **Partition**, **Size**, **Type**, **Filesystem** (whether pytsk3 could open a file system on it; always `Yes` for an image without a partition table), **Encryption** and **Files** (entries in its root folder). **Rescan Partitions** detects the partitions of the image again.

**Encryption** says whether the first 512 bytes of the partition hold the signature of a BitLocker or a LUKS volume. An image without a partition table is checked at its start. A partition with such a signature is usually an encrypted volume, but the signature alone does not show that its data is encrypted now (for example a BitLocker volume whose decryption had not ended). This is detection only: SurfSifter cannot decrypt BitLocker or LUKS volumes.

- `BitLocker`: the BitLocker signature `-FVE-FS-`, or the header of BitLocker To Go on a FAT volume (the OEM id `MSWIN4.1` together with the BitLocker identifier). Such a partition can show **Filesystem** `Yes`: a BitLocker To Go volume has an unencrypted FAT part (according to the libbde format description, with the BitLocker To Go reader), and an image without a partition table always shows `Yes`.
- `LUKS`: the LUKS signature (LUKS1 and LUKS2).
- `Not detected`: the 512 bytes were read and hold no BitLocker or LUKS signature. This does not mean that the partition is not encrypted: encryption of another kind is not checked.
- `Could not be read`: the first 512 bytes of the partition could not be read from the image, so nothing was checked (for example for a partition that the partition table places past the end of a truncated image).
- `Not checked`: the partitions were detected before this check existed (an image added with an earlier version). **Rescan Partitions** checks them.

A partition with a BitLocker or LUKS signature is red in the bar; no other partition is red. When SurfSifter cannot open the file system of a partition of a partition table and the partition has a signature, the error names it: "The partition has a BitLocker signature. SurfSifter cannot decrypt BitLocker volumes." (for LUKS: "The partition has a LUKS signature. SurfSifter cannot decrypt LUKS volumes.").

## Adding a folder
**Add Folder** (beside **Add Evidence**, with a case open) opens a form:

- **Folder**: the folder to add. Refused are the case folder, a folder that holds the case folder, and the case's `evidences` and `logs` folders, because the application writes to them; they are recognised also when they are reached by another path (a link, a second mount, other upper and lower case). A folder that cannot be read is refused too.
- **Evidence name**: the folder name, until you change it. The name also gives the name of the evidence's folder in the case (`evidences/<name>/`, as described under Adding an image), so a name that gives the folder name of an evidence the case already has is refused. Also refused: a name without a letter or digit from a-z and 0-9, a name Windows reserves as a device name (`CON`, `PRN`, `AUX`, `NUL`, `COM1`-`COM9`, `LPT1`-`LPT9`) and a name with a character that cannot be shown. At most 64 characters.
- **The file times of this folder are the original times**: unchecked by default. Check it only when the times are those of the examined system, for example for an image mounted read-only. Then the modified time of the files, and the created time where the operating system reports one (Windows and macOS; not Linux), are stored in the file list. The accessed time is stored only for a folder that was on a read-only file system when it was added and is on one when **File List** runs: on any other file system the operating system updates the accessed time when a file or folder is read, also by SurfSifter, so the value found can be the time of that reading. The File List row and `manifest.json` say whether it was stored. Unchecked, the times stay empty: on a copied folder they can be the times of the copy. The choice is kept with the evidence and applies to every later **File List** run on it; it cannot be changed afterwards. To change it, remove the evidence and add the folder again. The modified and created times are not changed by reading, so they can be stored later in this way; the accessed time is left empty unless the folder is on a read-only file system.
- Writable folder: the form asks the operating system, and writes nothing to test it. A folder on a file system that is mounted read-only gets no warning (recorded as `no`). A folder that the current user may write to gets the warning "This folder can be written to" (recorded as `yes`). Where neither is known, the warning says so (recorded as `unknown`): on Windows for every folder that is not on a read-only volume, and elsewhere for a folder that the user may not write to on a file system that is not read-only, where another user or program still can. The answer is about the folder itself; a file system mounted below it can differ. The folder can be added in every case. Prefer a read-only mount or a write-protected copy.

What is recorded: the evidence with its name and the folder as it was given (no size); in the evidence database (`folder_evidence_options`) and in the case audit log the two choices and the folder that the given path resolves to, which differs when the path has a link (`Folder evidence options: <name> (id=N, folder=<path>, resolves to <path>): file times stored / not stored in the file list, folder writable when added: yes / no / unknown`; the entry has the level `WARNING` when the folder could be written to). A link in the path can be pointed elsewhere later: every **File List** run records the folder it reads in `manifest.json`, and warns in the run log when that is not the folder that was added.

Then the file list is made by a walk of the folder (see Extractors → System → File List → Directory evidence), as it is made with SleuthKit for an image. All extractors that find their files through the file list work on a folder as on an image.

What a folder cannot give:

- no deleted files, no unallocated space and no slack: only the files that are in the folder can be found;
- no partitions: the folder is one file system. A folder with several mounted partitions below it is listed as one tree, and nothing records where one file system ends;
- no copy in a case export: **Include source evidence files** exports image files only, not a folder (see Exports);
- no inode numbers, and no protection against change: a file is read from the folder as it is when an extractor runs. If the folder changed after the file list was made, run **File List** again; it adds new files and keeps the rows that are there, also of files that are gone.

## Moving an image: Relink Image
An evidence names its image by the path the image had when it was added. When the image is moved (or the case is opened on another workstation where the image is somewhere else), that path is gone: an extraction reports `Evidence source not found`, and the validation check **Evidence Files** reports the image as inaccessible. **Relink Image** (beside **Remove Evidence**, with a case open) points the evidence at the image in its new place. The extracted results, tags, reports and logs of the evidence stay as they are.

1. Select the evidence. The list shows each E01 evidence (a stored path ending in `.E01`, or another `.E` with two digits) with its stored path, and whether the image is found there. Folder evidences are not listed, because a folder cannot be checked by a hash, and neither are other kinds of source. A case without an E01 evidence shows "The case has no image evidence."
2. **Browse** to the first segment of the image in its new place (`.E01`). Its other segments must be beside it, as for **Add Evidence**.
3. **Check and Relink** checks the selected image in the background. The progress dialog shows the share of the image that has been read. **Cancel** ends the check and nothing is changed; a cancelled check is logged as a refused relink (see below). A file that is not a first segment is refused. So is the path the evidence already has: the message says so, nothing is changed, and nothing is logged.

The check compares what the case recorded about the image with the selected image:

- the size of the first segment file;
- the partitions (offset and length of each), when they were detected when the image was added. Their descriptions (the type of each partition as SleuthKit names it) are shown but not compared, because another version of the library can name a type otherwise;
- the media size, the bytes per sector and the number of sectors;
- the acquisition MD5 and SHA-1 stored in the image. A copy keeps them: a selected image that lacks a hash the evidence's image had differs;
- all header values the image has (for example case number, evidence number, description, examiner, notes, operating system and software of the acquisition), except the dates;
- MD5 and SHA-1 of all media data of the selected image, computed from start to end as `ewfverify` does. They are compared with the acquisition hashes recorded for the evidence, with the hashes computed at an earlier relink of the evidence, and with the hashes stored in the selected image (the integrity of the copy, so a damaged copy is found). Reading a large image takes long, about as long as `ewfverify` takes.

The acquisition and system dates of the header are not compared: libewf gives them in the local time zone of the workstation, so the same image shows other dates on a workstation in another time zone. The number of segments is not compared either.

The path is changed only if no compared value differs and at least one value that the case recorded about the image of the evidence was compared. The integrity of the copy must not differ, but it does not count as such a value: it shows that the selected image is intact, not which image it is. The message lists every value that is the same, that differs, or that was not compared, and why it was not compared; a long value is cut there, and a line feed or another character that draws nothing is shown as a mark (the logs keep the whole value). The relink is also refused while the evidence is being extracted or ingested (also when such a run was started during the check), and when the evidence was relinked or removed in another window in the meantime.

**Add Evidence** records the media size, the sector values, the stored hashes and the header values of an image when it is added. An evidence added with an earlier version has only the size of its first segment file and its partitions recorded: the check compares these (and the integrity of the copy). The other values are listed as not compared. After a relink that passed, the evidence has the full record of the image with its computed hashes, so the next relink compares everything. For an image without stored hashes, the computed hashes of the first relink cannot be compared with anything: they are listed as not compared, the other values decide, and the next relink compares them.

Each relink, and each refused relink (also a cancelled check and a check that could not read the image), is written to the case audit log (`Evidence image relinked: …` at the level INFO, `Evidence image not relinked: …` at the level WARNING) and to the evidence log, with the old and the new path, every compared value and the computed hashes; the entry of a relink in the `case_audit_log` table also keeps the image record the evidence had before (`old_ewf_info_json`). The old path stays only in these logs; the `manifest.json` files and the `process_log` rows of earlier runs keep the path they recorded. A case imported with **Source evidence files** has the copies of the images in its folder (`evidence_sources/…`), while its evidences still name the paths of the exported case: relink each evidence to its copy.

## Case directories
- When you create a case, you select a directory to store all outputs.
- The case directory contains extracted artifacts, analysis databases, reports, and logs.
- The case directory can be moved, renamed, copied or opened on another workstation. Every extractor names the files it copied relative to its output folder (`evidences/<evidence>/<output folder>/`) in its `manifest.json`, and the inventory of the Browser Inventory names them relative to the evidence folder (`evidences/<evidence>/`). An ingestion reads the files of the case folder it runs in, and never files of another one: in a copy of a case it reads the files of the copy. Runs of a version before this rule hold absolute paths; they are read the same way (the part of the path below the output folder is taken, or the file name if the path does not show the output folder), so they need no new extraction after a move. Existing manifests and inventory rows are not rewritten.
- A file that `manifest.json` names and that is not in the output folder stops the ingestion before it changes anything: each missing file is named as an error in the log of the evidence, the run is shown as `failed`, and the rows of an earlier ingestion of the run stay as they were.

## Opening another case
**Open Case**, **Create Case** and **Import Case** (when you choose to open the imported case) close the case that is open first. They close it only when no background work can still use its databases; otherwise a message says what is still running, and the open case stays open.

- While an evidence of the open case is being extracted or ingested (also by **Run All** of the Extractors tab and by **Case-Wide Extract & Ingest**), the change is refused at once and nothing is stopped: **Case Not Opened** (**Case Not Created** for **Create Case**, which then makes no case folder) names each such evidence, for example `• Evidence 'Laptop' is being extracted or ingested.` Cancel the run or wait until it has ended, then try again.
- Other background work of the thread pool, such as a download run that is ending, the processing of downloaded images, a timeline build or an export from the File List, is waited for up to 10 seconds, before anything of the open case is stopped. What such work still does in the window when it ends is done before the case is closed: a download run records its downloads and starts the processing of the images it downloaded, which is waited for within the same 10 seconds, and a message such as **Export Complete** is shown. If it has not ended by then, **Case Not Opened** names what is still running, for example `• The download run of evidence 'Laptop'`, and nothing is stopped.
- Then the evidence tabs are stopped as when the application closes, and their workers that are still ending, the build of the URL search index and the Overview statistics are waited for, again up to 10 seconds. If they have not ended by then, **Case Not Opened** says so: the open case stays open, but the background work of its evidence tabs was stopped. Try again in a moment, or open the case again to go on working with it.
- The window does not respond while it waits, except for what such work still does when it ends. While the open case is being closed, closing the window, **Open Case**, **Create Case**, **Import Case**, **Remove Evidence** and **Relink Image** do nothing; a line in the status bar says so.
- An extraction or ingestion that was started while the change waited refuses it as above; when it is found after the evidence tabs were stopped, the message also says that their background work was stopped.
- A case that **Create Case** made or **Import Case** imported before such a message stays where it is; the message names its database. Open it later with **Open Case**.

## Preserved context
- Extracted artifacts retain source context such as paths and timestamps **when available**.
- Timeline and correlation views rely on the original metadata recorded at extraction time.
