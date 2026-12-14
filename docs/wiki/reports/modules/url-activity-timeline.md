# URL Activity Timeline (Report Module)

Summarizes domain activity with first/last seen ranges and counts.

## Purpose
- Answer when specific domains or URLs were accessed.
- Highlight the most active domains in a time window.

## Inputs
- Timeline URL events (derived from browsing artifacts).
- URL tags and reference list matches.

## Filters and controls
- Filter by Tag: All URLs, Any Tagged URL, or a specific tag.
- Filter by Match: All URLs, Any Matched URL, or a specific list.
- Domain Contains: Text filter for domain names.
- Minimum Occurrences: Minimum number of events per domain.
- Show Individual URLs: Show URLs under each domain.
- Show Distribution: on by default. A small chart per domain, see Output.
- URLs per Domain: Limit URLs shown when expanded.
- Sort Domains By: Order by count or first/last seen.
- Max Domains to Show: Limit the domain list size.

## Output
- Per-domain activity summary with counts and first/last seen timestamps.
- Optional per-URL lists under each domain.
- Distribution (on by default): a small chart in each domain row, one bar per day, week, month or year (at most 80 bars), on one time axis for all rows from the first to the last event of the domains that get a small chart. A bar's height is relative to the busiest interval of its row, and every interval with events is drawn at least a fifth high, so a single event stays visible: the small charts show where the events are, not exact proportions. For counts to scale use the module [[reports/modules/url-visit-timeline|URL Visit Timeline]]. The small charts are drawn for the first 100 domain rows, with a note when there are more. If the events span more than 80 years (a far-off time in the evidence), no small charts are drawn and a note gives the span.

## Notes
- Requires timeline events that include URLs; run extraction before reporting.
