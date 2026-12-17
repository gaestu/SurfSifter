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
- A build writes the timeline once, at its end. **Open Case**, **Create Case**, **Import Case**, **Remove Evidence**, closing the evidence tab and closing the window stop a build that is running: the timeline stays as it was before the build. No message says that the build was stopped, unless a change of case is refused (its message then names the build); `processing.log` has a line for the start of a build and one when it was told to stop. Run Build Timeline again. A build that has started to write when it is told to stop ends normally.
- The note of an image event (`Image: …`) names the picture by the name the Images tab shows (see the Name shown section of the [[features/images/Overview|Images tab]]), not by the name of its copy in the case folder. The notes are written when the timeline is built: a timeline built with an earlier version, or before further extractors ran, keeps its notes until Build Timeline is run again. A picture has one image event (`Image: holiday_2019.jpg (cache entry time)`) at its time, worked out from all its finds (see the Time section of the [[features/images/Overview|Images tab]]): the earliest time of its browser cache entries, else the earliest modified time of its file on the file system. The note says which kind of time it is. A picture without such a time (a carved picture, for example) has no event. The event and its time do not depend on the order in which the extractors ran.
