# Site Engagement (Appendix Module)

Lists the site engagement and media engagement entries of Chromium browsers.

## Purpose
- Provide a complete listing of how often and how intensively sites were used, as supporting evidence.
- Print site engagement and media engagement in separate tables, because the two kinds of entries hold different values.

## Inputs
- Site engagement records from the **Chromium Site Engagement** extractor (the `Preferences` file of each profile).
- Tags applied to site engagement entries in Browser Inventory.

## Filters and controls
- Tags: Multi-select tag filter on site engagement entries.
- Browser: All browsers or one browser.
- Engagement Type: Both tables, Site Engagement only, or Media Engagement only.
- Minimum Score: Site engagement entries with a lower score are left out. Media engagement has no score and is not affected.
- Group By: No grouping (default), Browser, or Origin. Each table is grouped on its own. The group heading names the browser or origin, so that column is left out of the tables.
- Columns of the site engagement table: Score, Last Engagement (shown by default), Points Added Today, Last Shortcut Launch (hidden by default).
- Columns of the media engagement table: Visits, Playbacks, Last Playback (shown by default).
- Columns of both tables: Browser (shown by default), Profile, Source Path (hidden by default). Source Path is the path of the `Preferences` file on the evidence.
- The headers of the time columns say that the times are UTC: **Last Engagement (UTC)**, **Last Shortcut Launch (UTC)**, **Last Playback (UTC)**.
- Sort By: Score / Visits, Last Engagement / Playback (each highest or newest first, or the reverse), or Origin (A-Z, Z-A). The site engagement table sorts by score and last engagement, the media engagement table by visits and last playback. Entries with the same value are ordered by origin, browser and profile.

## Output
- A **Site Engagement** table and a **Media Engagement** table, each headed with its number of entries.
- Scores and points are printed with two decimals, as in the Site Engagement view of Browser Inventory.
- A table without matching entries says so.

## Notes
- All matching entries are printed; the list is not cut.
- The **Site Engagement** report section shows the same data as one table inside the report body; use the appendix for the full list.
