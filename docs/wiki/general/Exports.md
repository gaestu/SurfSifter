# Exports

Many tabs in SurfSifter support exporting data to external formats. This page summarizes the shared export behavior and case-level packaging functions.

---

## Case Export & Import

SurfSifter can package an entire case into a ZIP archive for archival, sharing, or migration between workstations. Both functions are available from the **Tools** menu.

### Export Case (`Ctrl+Shift+E`)

Opens the **Export Case** dialog. A case must be open first. The export always includes the case and evidence databases; additional content is controlled via checkboxes:

| Option | Description |
|--------|-------------|
| **Source evidence files** | Original image files (E01 segments, DD, etc.). May be very large. A folder that was added as evidence is not included; keep or copy the folder yourself. See **Sources that are not exported** below. |
| **Cached artifacts** | Extracted files from `carved/`, `cache/`, and `thumbnails/` folders. |
| **Reports** | Generated PDF reports from `reports/`. Included by default. |
| **Audit logs** | Case audit log and evidence logs, every file of each (`case_audit.log`, `logs/evidence_<id>.log` and the numbered full files), also the logs of an evidence that was removed from the case. |

A live **size estimate** updates as options change. Export runs in the background with a progress indicator and can be cancelled at any time.

**Sources that are not exported.** With **Source evidence files** chosen, **Export** first checks the source of each evidence in the background (the button reads *Checking sources...*). An image file is copied when its path is found and its files can be opened for reading (and its numbered segments have no gap, see *incomplete* below); for an E01, Ex01 or S01 image these are the files in its folder with the same name (case ignored) and an extension of `.E` with two digits or letters, or one that begins with `.S` or `.Ex`: its segments, and also files such as `disk.sha256` beside them. If one of these files cannot be opened, the image is left out as not readable. A source is left out when its path is:

- a folder (a folder that was added as evidence is not exported),
- not found at this path (for example the drive is not attached or the image was moved),
- not readable (the path cannot be looked at, the folder of an E01, Ex01 or S01 image cannot be listed, or the image or one of the files taken with it cannot be opened for reading),
- not a regular file,
- incomplete: an E01, Ex01 or S01 image of which a numbered segment is missing between the first one and the highest numbered one found, for example `.E02` when `.E01` and `.E03` are there (only extensions with the same letters as the image's own and two digits count; `.EAA` and the like are not looked at).

If a source will be left out, the dialog names each such evidence with its path and the reason and asks whether to export without them; **No** starts no export. The summary at the end of the export names them again.

The package records this in `export_manifest.json` under `evidence_sources`, one entry per evidence: `evidence_id`, `label`, `source_path`, `included`, `reason` and `files` (the names of its files in the package). `reason` is `null` for a source that is included, otherwise `folder`, `not_found`, `not_readable`, `not_a_file` or `incomplete`; without **Source evidence files** every evidence has `not_selected`.

`included` means the files listed under `files` were copied; whether the last segment of the image is there is not checked.

A file of a source that cannot be found or read while it is copied ends the export with an error, and the partial ZIP file is removed.

**Names of the source files in the package.** The files of a source are written as `evidence_sources/<evidence id>_<label>/<file name>`, for example `evidence_sources/1_Laptop/Laptop.E01`, so the files of each evidence lie in a folder of their own, also when two evidences have the same label or the same file name. For an evidence without a label, `evidence_<id>` takes the place of the label (for example `evidence_sources/3_evidence_3/disk.E01`). A label that is not usable as a folder name (for example one with `/` or `:`, or the label `..`) is changed for the folder as described under [[features/extraction/Overview|Extraction → Names of the copies]]; `label` in `export_manifest.json` is not changed. Packages of earlier versions name the files `evidence_sources/<label>_<file name>`. **Import Case** puts each file of a package at the path of its name in the case folder, in both forms. The evidences of the imported case still name the paths of the exported case; point each one at its copy in the case folder with **Relink Image** (see [[general/evidence-and-cases|Evidence and Cases]] → Moving an image).

No name is written twice into a package. If two files of an export would get the same name, the export ends with an error that names it, before the ZIP file is opened: no package is written, and a file that was at the destination stays as it was.

### Import Case (`Ctrl+Shift+I`)

Opens the **Import Case** dialog. Select a previously exported `.zip` file — SurfSifter validates the archive before importing. After import you are offered to open the case immediately. If the case that is open cannot be closed yet (see [[general/evidence-and-cases|Evidence and Cases]] → Opening another case), the imported case is not opened; it stays where it was imported, and the message names its database.

The case is imported into a folder named after its case id. A case id that is not usable as a folder name (for example one with `/` or `:`) is changed as described under [[features/extraction/Overview|Extraction → Names of the copies]], and the case is imported under the changed id.

If the destination folder already holds a case with that id, the dialog asks what to do:

| Choice | What happens |
|--------|--------------|
| **Cancel import** | Nothing is imported; the existing case is not touched. |
| **Import with renamed ID** | The case is imported as `<case id>-imported` (`-imported-2`, … if that is taken). |
| **Overwrite existing case** | After you type the case id, the folder of the existing case is renamed to `<case folder>.replaced-<UTC date and time>` (for example `CASE-001.replaced-20261208T101530Z`; `-2`, `-3`, … if that name is taken) in the same destination folder, and the imported case takes its place. Nothing of the existing case is deleted: its databases, extracted files, reports and audit logs stay complete in the renamed folder. The result names that folder, and the audit log of the imported case gets a line that it replaced a case and where that case is. SurfSifter never deletes the renamed folder; delete it yourself if you no longer need it, or open it like any case folder. If the imported case cannot be moved into place, the existing case is renamed back and the import ends with an error that says nothing was replaced. |

**Overwrite** is refused for the case that is open in SurfSifter: open another case first, or restart SurfSifter and import before you open a case.

---

## CSV Export
Most table-based views offer **Export CSV** via the toolbar or context menu. The export includes:
- All visible columns in the current table view.
- Applied filters are respected — only filtered/visible rows are exported.
- Column headers match the displayed names.
- UTF-8 encoding with BOM for Excel compatibility.

Tabs with CSV export:
- **URLs** — full URL list with domain, source, tags, and match status.
- **File List** — file system entries with path, size, timestamps, and tags.
- **Timeline** — fused event records with timestamps and sources.
- **Browser Inventory** subtabs — history, cookies, bookmarks, downloads, and other artifact tables.
- **OS Artifacts** subtabs — registry findings, jump lists, installed applications.
- **Images → Table** — image metadata in tabular format.
- **Images → Clusters** — cluster membership and similarity data.

## PDF Reports
The **Reports** tab generates PDF documents from Jinja2 templates.
- Main report PDFs use WeasyPrint.
- Appendix PDFs use Chromium-family browsers with supported headless print rendering (`Chromium/Chrome/Edge/Brave 131+`) by default when available, fall back to WeasyPrint when Chromium is missing, unsupported, or the Chromium render fails and WeasyPrint is installed, and are otherwise unavailable.

Reports include:
- Title page with case metadata and branding.
- Table of contents (auto-generated).
- Configurable report sections and modules.
- Appendix items (URL lists, file lists, image grids).
- Localization support (English and German).

See the **Reports Overview** page for details.

## Tag Summary XLSX (working document)
The **Reports** tab also provides a 📝 **Export Tag Summary** action that produces a single-sheet `.xlsx` working document for prosecutor review.

- Default save location: `<case>/reports/tag_summary_<evidence>.xlsx`. Saving outside the case workspace is refused to preserve forensic output isolation; if the file already exists, choose a new in-case filename rather than overwriting the prior export.
- Layout: one row per tag, then a heading with a ☐ checkbox for each artifact group (e.g. *Browser search terms*, *Stored sites*, *Bookmarks*, *Downloaded files*), followed by up to 10 sample rows per group and a "…and N more" indicator when truncated. Tagged image groups and image hash/reference-list matches include a **Thumbnail** column when the source artifact can be resolved under the selected evidence workspace.
- Sample selection is fully deterministic: rows are ordered most-recent first, then alphabetically, then by primary key, so two runs against identical evidence state always pick the same sample rows.
- Tagged images and the image hash matches of the *Reference-list matches* section are named by the name the Images tab shows (see the Name shown section of the [[features/images/Overview|Images tab]]), not by the name of the copy in the case folder. The **Path of the copy** column beside it is the path the case stores for the copy, relative to the folder of the evidence in the case folder or to the folder of the extractor that stored the picture first inside it; it is not the place of the picture on the evidence, and its file name need not be the name shown. The **Timestamp** column holds the time of the picture, worked out from all its finds (see the Time section of the [[features/images/Overview|Images tab]]), and the **Time from** column says its kind: `Cache entry` or `File modified`; both are empty for a picture without a time. Images are ordered by that time first, as the other groups (newest first, without a time last), whatever the order of the extractors. Images with the same time, and those without one, are ordered by that name, and images with the same name by SHA-256.
- A final *Reference-list matches* section lists URL/hash/file-list matches grouped by list name, also with one checkbox per group. Distinct artifacts only are counted (repeated matches against the same artifact within one list are collapsed).
- Tagged artifacts whose canonical type is not yet renderable in the workbook are surfaced as an explicit *Unsupported artifact type* placeholder section showing the count, so the export never silently omits tagged items.
- The workbook is written first; the export is then recorded in `process_log` with the actual write outcome, completion timestamp, and thumbnail renderer metadata. If the audit insert fails, the freshly written workbook is removed so an exported artifact never exists without a provenance entry.
- Inside the ZIP container the local-header timestamps are pinned (1980-01-01) so two runs that produce the same workbook content yield byte-identical bytes. The default workbook header points investigators to `process_log`; the auditable completion timestamp/provenance lives in `process_log` rather than in a wall-clock filename or visible workbook timestamp.
- Thumbnails are generated with Pillow, including optional `pillow-heif` registration when installed. Images that are missing, outside the selected evidence workspace, unreadable, or above SurfSifter's image pixel safety cap are skipped for thumbnail embedding; the artifact row remains in the workbook.
- The Tag Summary XLSX export ignores the current Tag tab filter — it always reflects the full set of tagged artifacts and reference-list matches for the selected evidence (the filter only controls the live UI views).

## JSON Export
- **Text Blocks** — export and import reusable text snippets as JSON via **Preferences → Text Blocks**.
- **Reference Lists** — URL, hash, and file pattern lists stored as text files in `reference_lists/`.

## Tag-based filtering
Most export operations respect the current tag filter — to export only tagged items, apply a tag filter before exporting. The Tag Summary XLSX export is the exception: it always exports the full per-evidence summary (see the section above).
