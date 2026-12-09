# History (Subtab)

History subtab - parsed browser history entries.

## Purpose
- Review visited URLs with timestamps and visit metadata.
- Tag and inspect history records for analysis.

## Inputs
- Browser history tables in the evidence database.

## Filters and controls
- Filters: browser, profile, visit type, and URL text.
- Apply button to run the current filters.
- Context menu for details, open/copy URL, and tagging.

## Outputs
- Tags stored on selected history records.
- Detail dialog for a single record.

## Details dialog
- **Foreground Duration** (Chromium): how long the page of the visit was in the foreground, from `total_foreground_duration` in the `context_annotations` table of the History database. The dialog shows seconds below one minute, minutes and seconds below one hour, and hours and minutes from one hour on (the seconds are then left out), each with the milliseconds in brackets, for example "1m 5s (65432 ms)"; below one second, and for a negative value other than -1000, it shows milliseconds only, for example "999 ms". Chromium writes -1 second when it did not record the time; the dialog shows this as "Not recorded (stored as -1000 ms)".
- **Page End Reason** (Chromium): how the page of the visit ended, from `page_end_reason` in the same table, shown as name and code, for example `end_new_navigation (4)`. The names are those of the enum `PageEndReason` of Chromium in lower case: 0 `end_none`, 1 `end_reload`, 2 `end_forward_back`, 3 `end_client_redirect`, 4 `end_new_navigation`, 5 `end_stop`, 6 `end_close`, 7 `end_provisional_load_failed`, 8 `end_render_process_gone`, 9 `end_other`, 10 `end_hidden`, 11 `end_app_enter_background`. 0 (`end_none`) is Chromium's value for a page whose lifetime had not ended when the row was written. It is also the value Chromium leaves in the row it writes at the visit, before the page ends, and in the row of a synced visit; Foreground Duration is then -1000 ("Not recorded"). A 0 does not show that the page was still open. Another code is named `unknown_<code>`.
- Both show N/A when the History database has no value for the visit (no `context_annotations` table or column, no row for the visit, an empty value, a value that is not a number (for the page end reason: not an integer), a foreground time outside the range of a 64-bit integer, a `context_annotations` table in which `visit_id` is not the only key column or not an integer column, or one that could not be read; `processing.log` names the last two), for the history of other browsers, and for Chromium history ingested before these fields existed until it is ingested again. Ingested again from the same extracted History file, its visits get the values and keep their tags.
- **Duration** is a value of its own, `visit_duration` of the `visits` table of Chromium; it is not the foreground time.

## Notes
- URL actions open in the sandbox browser when available.
- After ingestion, History reloads with the filters shown above the table. Browser and profile options are rebuilt from the evidence data; a selected browser or profile that no longer exists falls back to "All".
