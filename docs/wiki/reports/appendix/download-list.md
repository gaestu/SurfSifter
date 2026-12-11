# Download List (Appendix Module)

Grid view of downloaded images with thumbnails, URLs, and hashes.

## Purpose
- Provide a visual appendix of all downloaded images.
- Filter by domain or tag to focus on relevant downloads.

## Inputs
- Download records from the case database (filtered for images).
- Tags applied to download entries.

## Filters and controls
- Domain: Filter by source domain (list is data-driven).
- Tags: Filter by tag (All, Any Tag, or a specific tag).
- Include URL: Show the source URL under each thumbnail.
- Include Hash: Show file hash under each thumbnail.
- Sort By: Order by date, filename, or URL.

## Output
- Grid of downloaded image thumbnails (200x200px) with URL and hash metadata.
- The URL is shown whole up to 1,800 characters and the domain up to 260, counted by their width as on the cards of the [[reports/modules/images|Images]] module (about 2,000 and 290 characters of an ordinary URL and host name; the domain is the host part of the URL as stored, which can hold a user name and a port). A longer value would make its card taller than a page, and such a card is left out of the PDF: the card shows its start, ending with `… listed in full after the images`, and after the grid a list headed `URLs not shown in full on the cards` (`URLs and domains not shown in full on the cards` when a domain is cut) names each such download (with its MD5 when **Include Hash** is on) and its whole URL or domain.
- When the appendix is printed with WeasyPrint (no supported Chrome found), the PDF is checked before it is written: a card that is missing or printed only in part is named (with its MD5 when **Include Hash** is on) under `Pictures not printed in full` at the end of the PDF.
- A download whose run did not verify TLS certificates has the mark `not verified` (German: `nicht geprüft`) in red on a line of its own under its URL. With **Include URL** off the line stands in the place of the URL: the mark is printed whatever the option is. If an image of the appendix has the mark, one sentence follows the image count: "Downloads marked 'not verified' were made without checking the TLS certificate of the server." (German: "Downloads mit dem Vermerk "nicht geprüft" wurden ohne Prüfung des TLS-Zertifikats des Servers gemacht."), the sentence of the [[reports/appendix/download-audit|Download Audit Log]] appendix. A filter that leaves out every marked image leaves out the sentence too. A download recorded as verified, or one without a recorded value, has no mark.

## Notes
- Thumbnails require Pillow; optional `pillow-heif` support is used when installed.
- Source files must resolve under the selected evidence workspace. Missing files, files outside that workspace, unreadable files, and images over the thumbnail pixel safety cap are shown without previews.
- Thumbnail bytes are embedded inline in the appendix output. Cache files under `report_thumbs/downloads/` are only a case-local write-through optimization and are not trusted as report-visible evidence.
- Only downloads classified as images are included.
