# Storage Keys (Subtab)

Storage Keys subtab - LocalStorage and SessionStorage key-value entries.

## Purpose
- Review individual storage keys and values by origin.
- Tag keys of interest for follow-up.

## Inputs
- Storage key tables from the evidence database.

## Filters and controls
- Filters: origin, storage type (local/session), browser, and key name text.
- Apply button to run the current filters.
- Context menu for details, copy values, and tagging.

## Outputs
- Tags stored on selected storage key entries.
- Detail dialog for a storage key record.

## Notes
- **Container** (#4): the Firefox container (Personal, Work, …) the data belongs to, with its name and number, `Work (2)`. The name comes from the `containers.json` of the same profile folder and partition ([[./profiles|Profiles]]); where that file was not read or has no such number, the number alone is shown, `Container 7`. The name is the one the file has now, which can be newer than the row. The cell is empty for data outside every container and for the other browsers. The details dialog says `None` for 0, and has no such line where the number is not known: a case ingested before has the numbers after **Ingest Results** of Firefox Browser Storage.
- Storage values may be large; use filters to narrow results.
- **Values that could not be read** (#233): the column Value shows the reason, `value not read (120 bytes stored, Snappy)`, so that such a value is not taken for an empty one. The context menu has no **Copy Value** for it.
