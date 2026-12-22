# Statistics (Subtab)

View extractor run statistics (summary cards)

## Purpose

- Summary cards showing extractor run statistics per evidence.
- This subtab is within the Audit tab for each evidence.

## Inputs

- Evidence database extractor run statistics tables.

## Filters and controls

- Read-only summary cards (no filters).

## Outputs

- Visual summary only; no exported output from this subtab.

## Status

Extraction and **Ingest Results** share one card per extractor. The status badge shows the outcome of the whole run; hover over it to see the outcome of each phase (`Extraction: partial`, `Ingestion: success`).

- An ingestion never shows a better outcome than the extraction it ingested. When the extraction ended `partial`, `cancelled`, `error` or `failed` and the ingestion succeeded, the badge shows `PARTIAL`. When the ingestion found nothing to ingest (`skipped`), the badge shows the extraction's outcome.
- When the ingestion itself ends `partial`, `error` or `cancelled`, the badge shows that. A run or a phase that failed is a red `FAILED`, whether it is stored as `error` or as `failed`.
- Ingesting again uses the outcome of the extraction, not of the earlier ingestion. A new extraction starts the card over.
- When **Run All** or the case-wide run reuses existing output, the card shows the outcome recorded in that output's `manifest.json` (`partial` or `failed`), or `OK`. Output of a run that ended `error` or `cancelled` is not reused; the extractor runs again (Extraction tab → When output is reused).
- Cards from runs before this change have no extraction outcome: until the extractor is extracted again, the badge after an ingestion shows the ingestion's outcome only.

## Notes

- Moved from standalone Statistics tab to Audit subtab.
