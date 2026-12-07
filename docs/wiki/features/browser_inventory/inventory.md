# Inventory (Subtab)

Inventory subtab - shows discovered browser artifact files and their status.

## Purpose
- Review raw browser databases and cache artifacts found during extraction.
- See extraction and ingestion status at a glance.

## Inputs
- Browser inventory records from the evidence database.
- Extracted artifact paths on disk.

## Filters and controls
- Filters: browser, artifact type, and status.
- Refresh button to reload the inventory list.
- Table context menu for details and file/path actions.

## Outputs
- Detail dialog for the selected artifact.
- Copy/open actions for artifact paths.

## Notes
- Re-ingest actions are handled in the Extraction tab.
- **Extracted Path** is the path of the copy below the folder of the evidence in the case (`evidences/<evidence>/`), for example `chromium_history/chrome_Default_p0_ab12cd34_History`. Its first part is the output folder of the extractor. Rows of a version before this rule can show an absolute path of the workstation, or a path below the output folder.
- **Open Extracted File** shows the copy in the file manager (on Linux it opens the folder that holds it), in the case folder that is open, also after the case folder was moved. A row with an absolute path of an earlier version is found by its part below the evidence folder; a row with a path below an output folder, or with the file name only (Firefox Cache, in the folder of its run), is found if exactly one output folder of the evidence holds that file.
- The list has one row per extracted file and run. **Ingest Results** for a run that was ingested before replaces that run's rows; rows of other runs stay. A case from before this was fixed can still list a file several times for one run until that extractor is ingested again. The same holds for the artifact rows of the run (URLs, history, cookies, bookmarks, …): see Extraction → When a run is ingested again.
