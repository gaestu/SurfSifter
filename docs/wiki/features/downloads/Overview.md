# Downloads (Tab)

## Purpose

- Central place where files from found URLs can be downloaded
- Lets you select URLs to fetch and review the files/images that were retrieved.

## When to use
- When you need to pull down files referenced in extracted URLs.
- When you want to review or export downloaded artifacts.

## Data sources
- Case database tables for URLs, tags, and download metadata.
- Case downloads folder (stored files and thumbnails).

## Key controls
- Settings toggle (max concurrent downloads, size limit, timeout, thumbnail generation).
- Subtabs with counts: Available, Images, Other Files.
- Per-subtab filters and actions (see subtab pages).

## Outputs
- Downloaded files saved under the case downloads folder. A file is stored as `<host>/<file name of the URL>`; characters other than letters and digits (of any script), `-`, `_` and `.` become `_`. A name that is still not usable as a file name (a name of dots, a device name of Windows, a very long name) is changed and gets `~` and eight hex characters at its end. A name that a file in the folder has already, that another URL of the same download has, or that a row of an earlier download records (also when its file is gone) is not used again: the file gets the next free number (`name.ext`, `name_2.ext`, `name_3.ext`). No download replaces or removes the file of another; a download that fails removes only the file it created itself, and if it cannot remove it, the download ends without a retry and its error names that file. The folder `thumbnails` holds the thumbnails; the downloads of a host of that name go to `_thumbnails`.
- Download metadata (hashes, timestamps, status) written to the case database. Every download has a row of its own, also a second download of the same URL (from a new selection, or with **Start** again in the download dialog); the row of an earlier download keeps its path and its file.
- Download audit events (one final row per requested URL) written to evidence `download_audit`.

## Subtabs
- [[./available-downloads|Available Downloads]] - Available Downloads subtab - browse and select URLs for download.
- [[./downloaded-files|Downloaded Files]] - Downloaded Files subtab - view downloaded non-image files.
- [[./downloaded-images|Downloaded Images]] - Downloaded Images subtab - view downloaded image files with thumbnails.

## Notes
- Download attempts are auditable from the Audit tab under **Download Audit**.
