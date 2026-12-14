# Downloaded Images (Report Module)

Shows completed image downloads in a visual grid with metadata.

## Purpose
- Review images that were downloaded by the browser.
- Filter by domain or tag to focus on specific sources.

## Inputs
- Download records flagged as completed image downloads.
- Tags applied to download entries.

## Filters and controls
- Domain: Filter by source domain (list is data-driven).
- Tags: Filter by tag (All, Any Tag, or a specific tag).
- Sort By: Order by date, filename, or URL.
- Show Filter Info: Display selected filters below the grid.

## Output
- Image grid with thumbnail, URL, hashes, and download timestamp.
- A download whose run did not verify TLS certificates has the mark `not verified` (German: `nicht geprüft`) in red after its URL (on a line of its own for a download without a URL). If an image of the module has the mark, one sentence follows the images: "Downloads marked 'not verified' were made without checking the TLS certificate of the server." (German: "Downloads mit dem Vermerk "nicht geprüft" wurden ohne Prüfung des TLS-Zertifikats des Servers gemacht."), the sentence of the [[reports/appendix/download-audit|Download Audit Log]] appendix. Only the images the module prints count: a filter or **Max Images** that leaves out every marked image leaves out the sentence too. A download recorded as verified, or one without a recorded value, has no mark.
- The report PDF is checked before it is written: a card that did not fit on a page (a very long domain, for example) and is missing or printed only in part is named, with its MD5, under `Pictures not printed in full` at the end of the PDF.

## Notes
- Thumbnails require Pillow; optional `pillow-heif` support is used when installed.
- Source files must resolve under the selected evidence workspace. Missing files, files outside that workspace, unreadable files, and images over the thumbnail pixel safety cap are shown without previews.
- Thumbnail bytes are embedded inline in report output; evidence-derived text fields are HTML-escaped during rendering.
- Only downloads classified as images are included.
