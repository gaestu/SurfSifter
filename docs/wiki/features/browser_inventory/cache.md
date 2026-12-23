# Cache (Subtab)

Cache subtab - browser cache entries.

## Purpose
- Review cached resources captured from browser caches.
- Filter by domain or content type for targeted analysis.

## Inputs
- Cache entries tables from the evidence database.

## Filters and controls
- Filters: browser, domain, and content type.
- The browser filter lists the browsers of all cache entries and searches all pages. The browser of a Firefox Cache entry comes from the path of the cache file (Firefox, Tor Browser, a Firefox fork such as LibreWolf); the cache of another program with the same format (Thunderbird), or of a fork in a folder with an unusual name, is shown as Firefox.
- The browser of an entry of a Chromium cache comes from the folder of the browser in the path (Chrome, Edge, Brave, Opera, Vivaldi and the others that Chromium Cache searches). A release channel is a browser of its own (`Chrome_beta`, `Edge_dev`). The names of the user and of the image do not count. A cache in no such folder is shown as Chromium: Chromium itself, a program with an embedded browser, or a browser in another folder than its usual one (Chrome Portable, Chrome for Testing, Chrome on Android, a copied profile folder). A program folder with the folder name of a browser on Linux (`google-chrome`, `microsoft-edge`), or with `Opera GX` in its name, is shown as that browser. In both cases look at the source path. An entry of Safari Cache is Safari. The browser is worked out when the entries are shown, so it applies to every case without a new run.
- Apply button plus pagination controls and page size.
- Context menu for details, open/copy URL, and tagging.

## Outputs
- Tags stored on selected cache entries.
- Detail dialog for a cache record.

## Notes
- Cache views are paginated to handle large datasets.
- An entry of a Chromium cache without a time in the cache has no time here either, and comes after the entries with one (#256). The entries of a Service Worker CacheStorage of a newer browser version are all so. Rows ingested with v0.5.1-beta or earlier show 1 January 1970 or the time of the ingestion for them: run **Ingest Results** of Chromium Cache again.
