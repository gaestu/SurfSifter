# Registry Findings (Subtab)

Registry Findings subtab - extracted registry indicators.

## Purpose
- Review OS registry indicators linked to browser activity.
- Filter by indicator type to narrow findings.

## Inputs
- OS indicators table in the evidence database.

## Filters and controls
- Filter: indicator type.
- Export CSV button.
- Table view with sortable columns.

## Outputs
- CSV export of the current registry findings view.

## Notes
- Indicator coverage depends on available registry artifacts.
- The **Partition** column is the partition the hive or plist was read from. Registry Reader reads the hives of every partition, so an image with two Windows installations has two sets of findings. The column is empty for findings ingested before the partition was recorded. The CSV export has the partition as its last column.
