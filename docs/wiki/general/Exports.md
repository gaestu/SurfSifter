# Exports

Many tabs in SurfSifter support exporting data to external formats. This page summarizes the shared export behavior and case-level packaging functions.

---

## Case Export & Import

SurfSifter can package an entire case into a ZIP archive for archival, sharing, or migration between workstations. Both functions are available from the **Tools** menu.

### Export Case (`Ctrl+Shift+E`)

Opens the **Export Case** dialog. A case must be open first. The export always includes the case and evidence databases; additional content is controlled via checkboxes:

| Option | Description |
|--------|-------------|
| **Cached artifacts** | Extracted files from `carved/`, `cache/`, and `thumbnails/` folders. |
| **Reports** | Generated PDF reports from `reports/`. Included by default. |
| **Audit logs** | Case audit log and evidence logs, every file of each (`case_audit.log`, `logs/evidence_<id>.log` and the numbered full files), also the logs of an evidence that was removed from the case. |

A live **size estimate** updates as options change. Export runs in the background with a progress indicator and can be cancelled at any time.

**The image is not part of a package.** A package is for archiving a case and opening it again: it holds the databases and what the options above add, never the image of an evidence (or a folder that was added as evidence). Keep the image yourself, as you keep the original. An evidence of an imported case names its image by the path the image had in the exported case. Where the image is found at that path, the imported case reads it as before; otherwise point the evidence at the image in its place with **Relink Image** (see [[general/evidence-and-cases|Evidence and Cases]] → Moving an image). Versions up to 0.5.1-beta had the option **Source evidence files**, which copied the image into the package; see Import Case for such packages.

No name is written twice into a package, and no two names that differ only in upper and lower case (`img.E01` and `img.e01` in one folder): Import Case refuses such a package, because unpacked on a file system that ignores case (Windows, macOS) one file would be written over the other. If two files of an export would get the same name, or names that differ only in case, the export ends with an error that names both, before the ZIP file is opened: no package is written, and a file that was at the destination stays as it was. Names are compared as SurfSifter compares the names of the files it writes: `a` and `A` are one name, and so are the two Unicode forms of `é`; `ß` and `ss` are not. Do not rename files that an extractor wrote to get round it: the databases and the manifests of the extractors refer to them by their names. Export without the option that adds them (the message names both files).

### Import Case (`Ctrl+Shift+I`)

Opens the **Import Case** dialog. Select a previously exported `.zip` file — SurfSifter validates the archive before importing. After import you are offered to open the case immediately. If the case that is open cannot be closed yet (see [[general/evidence-and-cases|Evidence and Cases]] → Opening another case), the imported case is not opened; it stays where it was imported, and the message names its database.

What the validation and the import check:

- **Every file is compared with its SHA-256** of `export_manifest.json`: by the validation, and again by the import while it writes each file. A file that does not match ends the import with its name, and nothing is imported: the files are written into a temporary folder first, so a case that is already there stays as it is, also with **Overwrite**. A file whose data in the ZIP file is damaged (a wrong CRC-32, damaged compressed data) is refused the same way, with its name. Each file is read once by the validation and once by the import, in pieces, so a large package needs no more memory than a small one; it takes longer than before, when the validation compared only a sample of up to 10 files (on a test machine a package of 3 GB of files: validation about 5 s instead of 3.5 s, import about 6.5 s instead of 4 s).
- **Entry names:** a package that holds an entry name twice (in the ZIP file, or listed twice in the manifest), or two names that differ only in upper and lower case (compared as for the export), is refused before anything is written; the message names the entries. Packages of earlier versions can hold such names.

A package written with **Source evidence files** by version 0.5.1-beta or earlier holds the image files under `evidence_sources/`. Import Case reads such a package and does not write these files into the case: the validation checks only that they are in the package. They are not compared with their SHA-256 and not read, and the rules for the names do not apply to them, since they are not written. The details shown after the validation and the message at the end of the import say how many image files are left out. The evidences keep the paths of their images; point each one at its image with **Relink Image**. To keep such a copy of an image, take it out of the ZIP file yourself.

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
The views listed below offer a CSV export. The export includes:
- All visible columns in the current table view.
- Applied filters are respected — only filtered/visible rows are exported.
- Column headers match the displayed names.
- The files are UTF-8 without a byte order mark. Excel can show characters such as `ä` or `é` wrongly when such a file is opened with a double click. Open it from Excel instead: **Data → From Text/CSV**, choose the file, and set **File origin** to `65001: Unicode (UTF-8)`.

Tabs with CSV export:
- **URLs** — full URL list with domain, source, tags, and match status.
- **File List** — file system entries with path, size, timestamps, and tags.
- **Timeline** — fused event records with timestamps and sources.
- **OS Artifacts** subtabs — registry findings, jump lists, installed applications, application execution, user activity, Shellbags, AppCompatCache.
- **Images → Clusters** — cluster membership and similarity data.

The **Browser Inventory** subtabs and **Images → Table** have no CSV export.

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
