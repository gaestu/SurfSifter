# Timeline (Tab)

Unified, filterable timeline built from multiple extracted artifacts.

## Purpose
- Combine events from many sources into a single investigative timeline.
- Support filtering, tagging, and export for reporting.

## When to use
- After ingestion to build a cross-artifact time view.
- When you need to export or tag timeline events for analysis.

## Data sources
- Evidence database timeline table (built from artifact sources).
- Source artifacts such as history, downloads, cookies, bookmarks, sessions, and jump lists.

## Key controls
- Build Timeline button (generates the unified timeline).
- Filters: event type, confidence, tag, and date range.
- Actions: Tag Selected, Export CSV, Refresh, pagination controls.

## Outputs
- Timeline events stored in the evidence database.
- CSV export of the filtered timeline view.

## Subtabs
- None

## Notes
- Build Timeline must be run at least once to populate data.
- The note of an image event (`Image: …`) names the picture by the name the Images tab shows (see the Name shown section of the [[features/images/Overview|Images tab]]), not by the name of its copy in the case folder. The notes are written when the timeline is built: a timeline built with an earlier version, or before further extractors ran, keeps its notes until Build Timeline is run again. An image has an event only when it has a time stamp; the time stamp of an image is the one its first ingestion gave it (of the extractors, the Chromium and Firefox cache extractors give one, when the cache entry has a time), so whether a picture has an image event still depends on which extractor stored it first.
