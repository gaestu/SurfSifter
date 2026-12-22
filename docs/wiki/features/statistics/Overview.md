# Statistics (Audit Subtab)

Summary cards showing extractor run statistics.

## Purpose
- Summarize extractor run status and counts for the current evidence.
- Quickly spot failures, partial runs, or skipped extractors.

## When to use
- After ingestion to confirm what was discovered and ingested.
- When diagnosing extraction issues or gaps in data.

## Data sources
- Evidence database extractor run statistics tables.
- In-memory statistics collected during extraction runs.

## Key controls
- Read-only cards with per-extractor status and counts.
- Aggregated totals card across all extractors.

## Outputs
- Visual summary only; no exported output from this subtab.

## Counts on a card
Extraction and ingestion of an extractor share one card.
- **Discovered**: what the extraction found.
- **Ingested**: what the last ingestion of the extractor wrote. An ingestion replaces the earlier rows of the extractor and its counts; the counts are not added up. A failed or cancelled ingestion changed nothing: the card shows no ingested counts and the status `FAILED` (stored as `error`, as in `process_log`; as `failed` by earlier versions) or `CANCELLED`, and the rows of the earlier ingestion stay in the tables (see Extraction → What an ingestion does with the earlier rows).
- **Failed** and **Skipped**: those of the extraction plus those of the last ingestion.
- Cards written by an earlier version: a card that shows the sum of several ingestions is corrected the next time its run is ingested. If the run had already been ingested, failed counts of earlier ingestions stay under **Failed** until the extractor is extracted again.

## Notes
- Statistics is a subtab within the **Audit** tab (moved from a standalone tab).
- Access via the Audit tab's Statistics subtab within each evidence.
