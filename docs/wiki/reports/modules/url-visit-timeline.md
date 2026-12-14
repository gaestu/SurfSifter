# URL Visit Timeline (Report Module)

Draws a bar chart of the visits and other traces of chosen URLs or domains over time, one chart per URL or domain.

## Purpose
- Show how often and when a URL was visited: every day for a month, or once at the start and once at the end.
- Show such a pattern in a report without a table of hundreds of visits.

## Inputs
- Browser history (each visit is one record).
- Other traces: downloads (start time), bookmarks (time added), session tab entries (time of the entry) and, per domain only, cookies (time created and time of last access).
- URL tags and reference list matches, to choose the URLs.

## Filters and controls
- Title / Description: show or hide, with optional custom text.
- Grouping: per exact URL, or per domain. A domain is the registered domain with all its subdomains: `www.example.com`, `mail.example.com` and `example.com` are counted together as `example.com`. The domain is worked out from the list of public suffixes that comes with the program; nothing is fetched from the internet.
- URLs with Tag: any tag or one tag.
- URLs with Match: any reference list or one list.
- URL Contains: text, several separated by commas. Per domain, the text must be in the domain (otherwise a search URL with `?q=casino` would choose the search engine).
- At least one of tag, match and text must be set; a URL is chosen if it meets any of them. Without a choice the module draws nothing and shows a message, so that a report never holds a chart for every URL of the case.
- Include Other Traces: on by default. Off counts visits only.
- From Date / To Date: limit the records and the chart to a period (whole days, UTC, in the form YYYY-MM-DD).
- Interval: Automatic, Day, Week (Monday to Sunday) or Month. Automatic takes the smallest of day, week and month that keeps the chart at 120 bars or fewer, and one bar per year if even month gives more.
- No chart has more than 1000 bars. If the chosen interval would give more, the chart uses the next coarser one and says so under the chart. If even one bar per year gives more, no chart is drawn and a note gives the first and last time. One time far off (an evidence can hold a year like 2999) widens the chart this way; the note shows it, and From Date / To Date cut it off.
- Show Bar Chart: on by default. The bar chart with the strip of intervals with records.
- Periods of Activity: Off, or a new period after more than 1, 7, 30 (default) or 90 days without records.
- Show Day Calendar: off by default. Shows the records per day.
- Bar chart, periods and calendar can each be shown or left out; the summary of each URL or domain is always shown.
- Show Table of Records: off by default. Lists every counted record under its chart.
- Limit: 10, 25 or 50 charts; the URLs or domains with the most visits first.
- Show Filter Info: show the settings below the charts.

## Output
For each URL or domain, in this order:
- first seen, last seen, number of visits, the number of other traces by kind, and the number of records without a time (they are not in the chart or the calendar),
- the periods of activity (unless off): the records grouped into periods, a new period after a stretch of more than the chosen number of days without records. For each period: first and last record, records, visits, days with records and the number of days without records before it. At most 100 periods are listed, with a note on the rest. Example: one visit in May 2020, one in March 2021 and 2,446 from August 2025 give three periods, with gaps of about 10 months and over 4 years,
- the bar chart (if on) from the first to the last record: one bar per interval, its height the number of records in the interval. Visits are blue; other traces are orange and stacked on top. Under it a thin strip marks every interval with at least one record: the bars are to scale, so one visit next to hundreds is too low to see, and the strip shows it. Then the first and last interval, the interval and the highest count per interval,
- the day calendar (if on): one row per month with records, one cell per day with its number of records, shaded from light (few) to dark (as many as the busiest day shown). A run of months without records is one line ("52 months without records"). At most 120 months with records are shown, with a note on the rest,
- the note that times are UTC and that a stretch without records is not proof of no visit,
- optional: the table of records with time, kind, browser, profile and source file (per domain also the URL or cookie host).

## What the chart counts
- A **visit** is a row of the browser history. A **trace** is any other record that shows the URL at a time: a download, a bookmark, a session tab entry, or a cookie of the domain.
- Cookies belong to a host, not to a URL, so they are counted per domain only.
- Every record is counted as it is stored. A visit found in two sources (two profiles, a copy of a database) is counted twice; the table of records shows the source of each.
- Times are UTC.

## Notes
- **An empty stretch is not proof that the URL was not visited.** The chart counts the records the evidence still holds. Browsers delete old history (Chromium after about 90 days), the user can clear it, and a private window leaves no history.
- The chart is made of HTML bars and looks the same in the preview and in the PDF.
- The URL Activity Timeline module stays as it was; it lists domains with first and last seen times and counts.
