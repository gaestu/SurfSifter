# Troubleshooting

## Install and dependency issues
**Symptom:** App fails to start or crashes during import.
- Ensure required system packages are installed (libewf, libtsk, cairo/pango stack).
- Confirm your Python version is **>= 3.10, < 3.14**.

**Symptom:** PDF reports fail or render incorrectly.
- Verify `libpango`, `libcairo`, and related GTK dependencies are installed (Linux).

**Symptom:** Appendix PDFs are slow or fall back to WeasyPrint.
- Install a recent Chromium-family browser (Chromium, Chrome, Edge, or Brave).
- Appendix PDFs use Chromium `131+` by default when available; if Chromium is missing, unsupported, or the Chromium render fails at runtime, SurfSifter falls back to the slower WeasyPrint path when WeasyPrint is installed.
- Chromium appendix rendering is intentionally disabled when SurfSifter runs as `root`, because Chromium sandboxing would be unavailable in that mode. Run SurfSifter as a non-root user to use Chromium appendix rendering.
- If appendix generation still fails, review the evidence `process_log` entries for `chromium_probe` and/or `chromium_appendix_pdf`, depending on how far the export progressed.

## Optional features not available
**Symptom:** A feature is missing (e.g., Jump Lists, cache decompression, Safari).
- All artifact-parsing libraries are now installed by default. Re-run `poetry install` to ensure they are present.

**Symptom:** `No ESE library available. Install libesedb-python or dissect.esedb ...`
- Source install: re-run `poetry install` (libesedb-python is now a standard dependency).
- Prebuilt release binary: update to the latest release/installer build.

## External tools not detected
**Symptom:** Carving or metadata features are disabled.
- Ensure the tool is installed and available on your system `PATH`.
- Use the **Tools** tab to verify detection status.

**Symptom:** "SleuthKit (fls) is required" when adding an E01 image or running **File List**.
- The file list is generated with SleuthKit `fls`. Install SleuthKit (`sudo apt-get install sleuthkit`, Fedora: `sudo dnf install sleuthkit`) and check with `command -v fls`.
- Then run **File List** in the Extraction tab. Extractors that stopped with "File list required" must be run again; **Run All** does both.

**Symptom:** "File list generation failed" after adding an E01 image.
- The dialog gives the error. "No partition of the image could be listed" means that the file list has no entries and `fls` ended with an error; the text names the partitions and the reason for each. "The evidence could not be opened" means that SurfSifter could not open a file system in the image.
- The run log of the evidence and `manifest.json` in the File List output folder have the details. Run **File List** in the Extraction tab to try again.

**Symptom:** "File list incomplete" after adding an E01 image, or `Last generation: partial` in the File List row of the Extraction tab.
- `fls` failed on the partitions named there, so entries of those partitions can be missing from the file list, and extractors that use the file list do not find them. **Audit → Statistics** shows the File List run as `PARTIAL`.
- The run log of the evidence and `manifest.json` in the File List output folder (`incomplete_partitions`, `fls_errors`) have the error text of `fls`. Run **File List** again; if it stays `partial`, treat the files of that partition as not listed.
- A partition named as not listed (`Partitions: ... not listed: ...`) without a `partial` run is usually one without a file system, such as the Microsoft reserved partition. A partition with a BitLocker or LUKS signature is named with it (`not listed: 3 (Basic data partition) [BitLocker signature]`): such a partition is usually an encrypted volume and can hold files that SurfSifter cannot read, because it cannot decrypt BitLocker or LUKS volumes. A damaged partition, or an encrypted one without such a signature, looks like one without a file system, so check such a partition yourself.

**Symptom:** An extractor stops with "File list required": "No file list for this evidence. The extractor finds files through the file list and does not search the filesystem. Run the File List extractor first."
- The evidence has no file list. The Chromium, Firefox, Tor State, Safari and IE / Edge Legacy extractors, Jump Lists, Registry Reader, DPAPI Decrypt, macOS Plist Reader and Filesystem Images find their files only through the file list and do not search the image themselves, so nothing was extracted. **Audit → Statistics** shows the run as `ERROR`, and `manifest.json` of the run has the same text as a note.
- On an E01 image the file list is generated when the image is added. It is missing when `fls` was not found, when the generation failed or was cancelled, or when `extraction.auto_generate_file_list` is off. Run **File List** in the Extraction tab (the File List row there shows whether the file list has entries), then run the extractor again with **Run Extraction** or **Run All**. Both extract again: the output of a run that ended with an error is not reused. **Run All** runs File List before the other extractors.
- On directory evidence (a folder) the file list is made by a walk of the folder when the folder is added with **Add Folder**. It is missing for the same reasons except `fls`, which a folder does not need, and for a folder that is in the case from an earlier version. Run **File List** in the Extraction tab.
- A file list that exists but has no file for the extractor is not an error: the extractor finds nothing and does not search the image instead.

**Symptom:** An extractor stops with "File list discovery failed" and a text such as `File list discovery for history databases failed (database error): database is locked`.
- The extractor could not read the file list in the evidence database. The text after "(database error)" is the error of SQLite. The file list itself can be complete; the extractor did not search for files, also not on the automatically selected partition.
- `database is locked`: the evidence database was in use by another task or program and did not become free in time. Wait until other runs on this evidence have finished, then run the extractor again.
- `no such table: file_list`: the evidence database has no file list table. It is damaged or was not created by SurfSifter; running the extractor again does not help.
- To repeat the run, use **Run Extraction** or **Run All**. Both extract again: the output of a run that ended with an error is not reused (Extraction tab → When output is reused).
- **Audit → Statistics** shows the run as `ERROR`. `processing.log` has an entry for the failed query (`file_list query failed` or `file_list availability check failed`) and one for the run that ended. The reason is also a note in `manifest.json` of the run.
- Firefox Cache and Filesystem Images open the evidence database themselves. They report a database that they cannot open, or a case database that they cannot read, in the same way, with the reason after "(database error)".
- A text without "(database error)", such as `File list discovery for cookie databases failed (KeyError): 'browser'`, is an error of the program during the search for files. For most extractors the word in brackets is the kind of error, and `processing.log` has a line with the same text and the details of the error (the traceback) below it. Chromium Cache writes the text without the kind of error (`File list discovery for cache directories failed: …`), with the traceback below it in `processing.log`. Tor State, Chromium Sync Data, Firefox Sync Data and Firefox Transport Security (its search for `SiteSecurityServiceState.txt`) also write it without the kind of error; in `processing.log` their traceback is below a line `File list discovery failed: …` with the error text. Report the text and the traceback. Running the extractor again usually gives the same error.

**Symptom:** After adding a folder, "File list incomplete": "... folders or entries could not be read (...)", or the File List row shows `Last generation: partial - ...`.
- The walk of the folder could not read a folder or an entry (usually missing permissions on a mounted image), or found a name that is not valid UTF-8 and cannot be stored. The files below such a folder are not in the file list, and the extractors do not find them. The run log of the evidence and `manifest.json` in the File List output folder (`left_out`) name the entries with the error.
- Make the folder readable for the user that runs SurfSifter (for example mount the image with read permission for that user), then run **File List** again: it adds the files that are missing.
- Links that were not followed and special files are named too (`Last walk: ...`); they do not make the list incomplete. A link is not followed because it can point outside the evidence folder.

**Symptom:** The run log of **File List** warns: "The folder of this evidence is not the folder that was added".
- The path of the evidence has a link, and the link points to another folder than when the folder was added. The run listed the folder the link points to now; `manifest.json` has both (`folder_resolved`, `folder_resolved_when_added`). Rows of the folder that was added stay in the file list. If the change was not intended, point the link back; if another folder is to be examined, add it as an evidence of its own.

**Symptom:** The file list of a folder has no file times.
- The folder was added without **The file times of this folder are the original times**, or it is in the case from a version without the Add Folder form. The times are left empty on purpose: on a copied folder they can be the times of the copy. The File List row says `File times: not stored`. To store them, remove the evidence and add the folder again with the box checked.

**Symptom:** The file list of a folder has modified times but no accessed times; the File List row says `File times: stored, without the accessed time`.
- The accessed time is stored only for a folder that was on a read-only file system when it was added and is on one when **File List** runs. Elsewhere reading updates it, so it is left empty. The run log and `manifest.json` (`accessed_time_reason`) say which condition was not met. To get the accessed times, mount the folder read-only, remove the evidence and add the folder again. On Windows the check is whether the volume is read-only.

**Symptom:** **File List** cannot run: "No file list is available for this evidence".
- The evidence is neither an E01 image nor a folder. Its file list cannot be made, and the extractors that need the file list stop with "File list required".

## Evidence access problems
**Symptom:** E01 image fails to open or partitions are missing.
- Re-check that the image is not corrupted and all segments are present.
- Confirm libewf/libtsk are installed correctly on Linux.

**Symptom:** An extraction reports `Evidence source not found`, or the validation check **Evidence Files** reports an inaccessible evidence file.
- The image is no longer at the path it had when it was added: it was moved, its disk is mounted elsewhere, or the case was opened on another workstation or imported.
- If the disk or share is only not mounted, mount it at the same path again.
- Otherwise use **Relink Image** (beside **Remove Evidence**) to point the evidence at the image in its new place. The image is checked first; see [[general/evidence-and-cases|Evidence and Cases]] → Moving an image. Do not remove the evidence and add the image again: that deletes its results.

**Symptom:** "Evidence Tab Failed" after adding an image or a folder.
- The image or folder was added to the case, but its tab could not be set up. The message names the step that failed and the error.
- Close and open the case again: the evidence then has its tab. Do not add the image a second time: that makes a second evidence of the same image (versions after 0.5.0-beta ask for another name for it; versions up to 0.5.0-beta gave it the evidence folder of the first).
- If the message says that the file list was not generated, run **File List** in the Extractors tab of the evidence.

**Symptom:** The same image appears twice in a case, as two evidence tabs with the same name after the case is opened again.
- Versions before this fix could add an image twice when building its tab failed: they showed "Partition Detection Failed" although the partitions had been detected, and then added the image a second time without partitions. The case audit log has two "evidence added" entries for the image.
- Versions up to 0.5.0-beta also added two evidences whose names give one evidence folder without a question: the same image added twice, two images with the same file name from two folders (`/mnt/disk_A/suspect.E01` and `/mnt/disk_B/suspect.E01`), or two names that give one folder name (`PC_A` and `pc-a` both give `evidences/pc-a/`). Their tabs can have different names. Versions after 0.5.0-beta cannot add such a second evidence: **Add Evidence** asks for another name (see Evidence and Cases → Adding an image), **Add Folder** refuses the name, and the write of the evidence to the case database refuses it too. A case that has two such rows still opens; the following applies to it.
- Both rows use the same evidence folder (`evidences/<label>/`) and the same evidence database. **Remove Evidence** deletes that folder, so removing either row also deletes the results of the other one. The two rows look the same in the Remove Evidence dialog. **Remove Evidence** closes the tabs of both rows, and does not start while either of them is being extracted or ingested.
- To fix it, first copy the whole case folder and keep the copy: **Remove Evidence** deletes the evidence folder of both rows, including their run records (the process log in the evidence database). The evidence log of each removed row (`logs/evidence_<id>.log`) stays in the case and ends with a line about the removal; versions up to 0.5.0-beta deleted it too. Then use **Remove Evidence** on both rows, add the image again and run the extractions again. The case does not have to be closed between removing and adding again: an evidence added under the same name gets a new database (versions up to 0.5.0-beta wrote its results to the deleted database of the removed one until the case was opened again, and they were lost then).

**Symptom:** An extractor ends with `PARTIAL` (Audit → Statistics), and `manifest.json` has a note `Skipped N … on partition P: …` or `Failed to copy …`.
- `Skipped`: the partition that the file list gives for these files could not be opened, or opened as another partition. The files are listed under `skipped_files` in `manifest.json`, with the reason; nothing was read from another partition in their place. The files of the other partitions were extracted.
- `Failed to copy`: the file is in the file list but could not be read on its partition. Where many files fail on one partition (Chromium Cache, Chromium Extensions, Firefox Cache, Filesystem Images), there is one note with the count and the files are under `failed_files`.
- Check the partition (File List row in the Extraction tab, `partitions` in the `manifest.json` of File List). See Workflow and Behavior → Partitions.

## Downloads made with versions up to 0.5.0-beta
**Symptom:** URLs of a case were downloaded in the Download tab with version 0.5.0-beta or earlier.
- These versions stored the file of a download under the host and the file name of its URL in the downloads folder of the evidence, without a check for a file that was there. Two downloads of URLs with the same host and file name, in one run or in two runs, wrote to one file, and **Start** again in the download dialog downloaded the URLs of the dialog again into the rows of the first run. Three kinds of rows of the table `downloads` can be left wrong by that:
  - a row with the status `completed` whose file does not hold its download: the file holds the other download, or the part of the other download that broke off, or, when both ran at the same time in one run, parts of both downloads, or the file is gone because the other download failed at the size limit or was cancelled while its file was written. The row still has the size and the hashes of its own download.
  - a row that stayed `pending`: the other download, whose row could not record the path of the file because the first row records it.
  - a row with the status `failed` that still records a path and a SHA-256: with **Start** again in the download dialog, the second download of a URL used the row of the first; when it failed, the row became `failed` and kept the path, size and hashes of the first download, whose file can still be there, hold a part of the second download, or be gone. The application lists no `failed` row under **Images** or **Other Files**; such rows are found in the table `downloads` of the evidence database (`status = 'failed'` and `sha256` not empty).
- A `completed` row: the row is listed under **Images** or **Other Files** of the Download tab. Under **Other Files**, **View Properties** shows its `SHA256` and its `Path`, relative to the case folder (the files are in `evidences/<evidence folder>/_downloads/`); under **Images**, the context menu has **Copy SHA256** and **Open Containing Folder**. Compute the SHA-256 of the file (for example with `sha256sum`) and compare it with the one of the row. If they differ, the file does not hold the download of the row. If the file is gone, **Open Containing Folder** under **Images** says `The file of this download is missing`.
- A `failed` row that records a path: check its file in the same way, with the `dest_path` and the `sha256` of the row in the table `downloads`. If the file is there and its SHA-256 is the one of the row, the file holds the first download of the row; the application still does not list it under **Images** or **Other Files**.
- A `pending` row: under **Available** of the Download tab, the **Status** column of its URL shows `pending` while no download runs, unless another download of the URL is completed or a newer one failed (Available shows **Images** at first; choose **All Types** to see the URLs of the other types). The row records no file and no hash. In every version a row is also `pending` when its download was not started: the row is written when the download dialog opens, so closing the dialog or **Cancel** before **Start** leaves it `pending`. It also stays `pending` when its run ended without reporting the download: a row becomes `completed` or `failed` only when its run reports the download. The status alone does not tell which of these happened.
- In all three cases, download the URL again. Since 0.5.1-beta a download never replaces a file: a name that a file in the folder has, or that a row of an earlier download records, is not given again, and **Start** again writes new rows. The new download gets a row of its own; the old row stays as it is. The **Status** column under **Available** shows one status for all rows of a URL: `completed` if one of its downloads is completed, otherwise the status of its newest row. So after the new download is `completed`, the column shows `completed`, whatever the old rows say; it does not tell that an old row needs a check. (Up to 0.5.1-beta the column showed the status that comes last in alphabetical order, so an old `pending` or `failed` row hid a completed download.) The new download is listed under **Images** or **Other Files** once it is completed.

## Certificate errors (proxy with SSL inspection, sites with a bad certificate)
Two cases look alike and are not the same:

1. **A proxy with SSL inspection.** The proxy signs every HTTPS connection again with a CA of the organisation. The CA is installed in the trust store of the system (on Debian and Ubuntu with `update-ca-certificates`), and a page or a download still fails with a certificate error.
2. **A site with a bad certificate** (self-signed, expired, made for another host name, an intermediate certificate missing). The certificate is not trusted by anybody, and the investigator needs to look at the site anyway.

SurfSifter opens an address in four ways, and each has its own trust store:

| Way | A CA installed in the system | A site with a bad certificate |
| --- | --- | --- |
| Downloads | Trusted. | **Do not verify TLS certificates** in the download dialog, per run; recorded with every download. |
| Sandbox Viewer | Trusted: the viewer hands the CAs of the system to its browser engine. | The viewer asks; **Open anyway** is recorded in the audit log of the case, shown in the viewer and stored with a screenshot. |
| External browser, Firefox | Trusted if `certutil`, `modutil` and `p11-kit-trust.so` are installed (Linux). | The warning page of Firefox ("Accept the Risk and Continue"). SurfSifter records the start, not what is done in the browser. |
| External browser, Chromium family (Chrome, Chromium, Brave, Edge) | Not by SurfSifter: these browsers read the NSS database of the user. One step by hand, below. | The warning page of the browser. SurfSifter records the start, not what is done in the browser. |

Downloads are described in [[features/downloads/Overview|Downloads]] → Certificates. The other three ways:

### Sandbox Viewer
- **The CAs of the system.** Each time a viewer opens, it reads the CA certificates of the system as Qt finds them (on Debian and Ubuntu the files below `/etc/ssl`) and trusts them in addition to what its browser engine (QtWebEngine) reads itself, which is the NSS database of the user (`~/.pki/nssdb`). If none can be read, the viewer opens as before and `processing.log` has one line: `Sandbox Viewer: the CA certificates of the system are not used (...); the viewer trusts only the CAs QtWebEngine reads itself`.
- **The profile of a viewer.** Every viewer has a browser profile of its own in a new folder `surfsifter-viewer-...` in the temporary folder of the system. Cache, cookies and permissions stay in memory; what the engine writes to disk (for example the list of visited addresses of that viewer) is in this folder and nowhere else. The folder is removed after the viewer is closed. If it cannot be removed, `processing.log` names it: `The profile folder of the Sandbox Viewer could not be removed: <folder>`. After a crash of the application a folder with this name can be left over; it can be deleted.
- **A certificate that is not trusted.** The viewer shows a question with the host, the error, and from the certificate the server sent: subject, issuer, valid from and to, and the SHA-256 fingerprint. The host is named in its ASCII form: an international name is given as `xn--...`, with the form the address bar shows on a line of its own, because a name with a letter of another script can read like another name. Subject and issuer are text of the server; each stays on one line, and a line break inside one is shown as a mark (`⟦U+000A⟧`). **Cancel** is the default: the page is not loaded and the status line says `Not loaded: the certificate of <host> is not trusted (<reason>).` **Open anyway** loads the page. An error that cannot be overridden (for example a host on the HSTS preload list) is not asked about; the status line gives the same sentence.
- **After Open anyway.** For as long as a page of that host is shown, the window title starts with `⚠ Certificate not verified` and a red line above the status line says so. That includes a page that a page of the host made itself (an address that starts with `blob:https://<host>/`) and the error page of a later load of that host that failed. Once a certificate was accepted in a viewer, the warning is also shown there for a page whose address names no web host (for example `blob:null/...`, made by a page that runs in a sandbox): the address does not say whose content it is, so the viewer does not call it verified. The choice holds for that host until this viewer is closed; another viewer asks again. There is no setting that accepts certificates in general.
- **The record.** Each **Open anyway** writes one line with the level WARNING to the audit log of the case (`case_audit.log`, and a row in the table `case_audit_log` with the category `sandbox` and the action `certificate_accepted`) and the same line to `processing.log`: `Sandbox Viewer: certificate accepted although not trusted: evidence_id=..., url=..., host=..., error=..., sha256=...`. `sha256` is the fingerprint of the certificate that was accepted. `url` and `host` are in their encoded ASCII form (an international name as `xn--...`), so the record cannot be read as another host. If no case is open, only `processing.log` gets the line, followed by `No case is open: the accepted certificate is not in an audit log of a case`.
- **Parts of a page.** A picture, a script or a frame whose certificate is not trusted is not loaded and not asked about; the status line counts them (`2 resources not loaded: certificate not trusted`). The same holds for content of a host whose certificate was accepted when the page of another host asks for it: it is shown only on the `https` pages of its own host, which carry the warning (an `http` page of that host does not get it either). So a page without the warning has no part that came over a connection with a certificate that is not trusted.
- **Screenshots.** A screenshot taken in the viewer stores whether the certificate of its page was verified; see [[features/screenshots/Overview|Screenshots]].

### External browser
SurfSifter never starts a browser with an option that ignores certificate errors: such an option would hide every error of the session. A site with a bad certificate is opened with the warning page of the browser. Each start is recorded in the audit log of the case, with the address, the method and, for Firefox, whether its profile got the CA store of the system (see [[general/Settings|Settings]] → Sandbox → What is recorded). SurfSifter cannot see what is done in the external browser after the start, so nothing of it is recorded: a screenshot that needs a record is taken in the Sandbox Viewer.

**Symptom:** Firefox, started by **Open with Firejail** or **Open External**, shows a certificate warning for every HTTPS site behind the proxy.
- Firefox on Linux trusts only the CAs it brings along, and SurfSifter starts it with a new, empty profile each time. Before the start, SurfSifter makes that profile trust the CA store of the system: it creates the certificate database of the profile (`certutil -N`) and registers the module `p11-kit-trust` in it (`modutil -add`). This needs `certutil` and `modutil` (Debian/Ubuntu: package `libnss3-tools`, Fedora: `nss-tools`) and the file `p11-kit-trust.so` (Debian/Ubuntu: `p11-kit-modules`, Fedora: `p11-kit-trust`).
- If one of them is missing or a call fails, Firefox starts as before and `processing.log` has one line that names what is missing: `Firefox trusts only the Mozilla CAs in this window, not the CA store of the system: ...`. Install the packages and open the address again. **Preferences → Tools** shows whether `certutil` and `modutil` are found. When it worked, `processing.log` has the line `Firefox profile <folder> trusts the CA store of the system; run: ...` with the two command lines. The entry of the start in the audit log of the case says it too: `firefox_system_trust=done; run: ...` with the two command lines, or `firefox_system_trust=not done: <reason>`.
- A Firefox that is installed as a snap (the default of Ubuntu) cannot be prepared this way: a snap sees neither the profile folder nor the module of the system. Nothing is written for it, and the same line says `... is a snap ...`. Use a Firefox installed as a package of the distribution (for example `firefox-esr`), or the Sandbox Viewer.
- This is done on Linux only.

**Symptom:** Chrome, Chromium, Brave or Edge, started by **Open with Firejail** or **Open External**, shows a certificate warning for every HTTPS site behind the proxy.
- These browsers do not read the trust store of the system. They read the NSS database of the user (`~/.pki/nssdb`; from Chromium 146 `~/.local/share/pki/nssdb`), also when they are started with a temporary profile and inside Firejail. SurfSifter does not change that database. Do one of the two once, as the user that runs SurfSifter:
  - import the CA: `certutil -d sql:$HOME/.pki/nssdb -A -t "C,," -n "<name>" -i <ca.crt>`
  - or register the trust store of the system: `modutil -dbdir sql:$HOME/.pki/nssdb -add p11-kit-trust -libfile /usr/lib/x86_64-linux-gnu/pkcs11/p11-kit-trust.so` (the path of the file differs between distributions)

If you still get errors, capture the logs from your case directory and open an issue with the steps to reproduce.
