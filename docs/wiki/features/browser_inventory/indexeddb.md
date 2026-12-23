# IndexedDB (Subtab)

IndexedDB subtab - IndexedDB databases and records.

## Purpose
- Review IndexedDB entries and metadata by origin and database.
- Tag relevant records for analysis.

## Inputs
- IndexedDB tables from the evidence database.

## Filters and controls
- Filters: origin, database name, and object store.
- Apply button to run the current filters.
- Context menu for details and tagging.

## Outputs
- Tags stored on selected IndexedDB records.
- Detail dialog for an IndexedDB entry.

## Notes
- **Container** (#4): the Firefox container (Personal, Work, …) the database belongs to, with its name and number, `Work (2)`. The name comes from the `containers.json` of the same profile folder and partition ([[./profiles|Profiles]]); where that file was not read or has no such number, the number alone is shown, `Container 7`. The name is the one the file has now, which can be newer than the row. The cell is empty for a database outside every container and for the other browsers. The details dialog says `None` for 0, and has no such line where the number is not known: a case ingested before has the numbers after **Ingest Results** of Firefox Browser Storage.
- **Source** names the table a row comes from: `Index Data` and `Unique Index Data` are rows of an index of Firefox (#258), with `users (index by_name)` as the object store and the key of their record; see [[../../extractors/firefox|Firefox]]. Their key and value are in Firefox's encoding, which a tooltip explains: `2023` is stored as `3134`. `Legacy Table` is a record from an `object_data_…` table of an old version. The column is empty for every other record.
- At most 5,000 rows are loaded for each database, those written first. Firefox Browser Storage writes the records before the rows of the indexes, so index rows do not take the place of records.
- IndexedDB schemas vary widely by site and browser.
