# Restored Tabs (Subtab)

Restored Tabs subtab - browser session restore data.

## Purpose
- Review tabs and windows that were open at last browser shutdown.
- Tag session entries tied to specific activity.

## Inputs
- Session restore tables from the evidence database.

## Filters and controls
- Filter: browser.
- Apply button to run the current filters.
- Context menu for details, open/copy URL, and tagging.

## Outputs
- Tags stored on selected session records.
- Detail dialog for a session entry.

## Notes
- **Container** (#4): the Firefox container (Personal, Work, …) an open or closed tab was in, with its name and number, `Work (2)`. The name comes from the `containers.json` of the same profile folder and partition ([[./profiles|Profiles]]); where that file was not read or has no such number, the number alone is shown, `Container 7`. The name is the one the file has now, which can be newer than the row. The cell is empty for a tab outside every container and for the other browsers. The details dialog says `None` for 0, and has no such line where the number is not known: a case ingested before has the numbers after **Ingest Results** of Firefox Session Restore.
- Session restore data reflects the last saved browser state.
