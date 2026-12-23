# Cookies (Subtab)

Cookies subtab - parsed cookies with domain and browser context.

## Purpose
- Inspect cookie values and metadata across browsers.
- Tag cookies tied to specific domains or activity.

## Inputs
- Cookies tables from the evidence database.

## Filters and controls
- Filters: browser and domain text.
- Apply button to run the current filters.
- Context menu for details, copy values, and tagging.

## Outputs
- Tags stored on selected cookie records.
- Detail dialog for a single cookie.

## Notes
- **Container** (#4): the Firefox container (Personal, Work, …) a cookie belongs to, with its name and number, `Work (2)`. The name comes from the `containers.json` of the same profile folder and partition ([[./profiles|Profiles]]); where that file was not read or has no such number, the number alone is shown, `Container 7`. The name is the one the file has now, which can be newer than the row. The cell is empty for a cookie outside every container and for the other browsers. The details dialog has the line only for a cookie in a container.
- Values may be encrypted or partially decoded depending on the source browser.
- Safari: a cookie whose value, path or expiry cannot be read is listed without it; the details dialog shows `Unknown` for the path and the expiry, and the **Expires** column too. The Browser Inventory row of its file is then `partial` and says how many (#258).
