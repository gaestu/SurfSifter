# Grid (Subtab)

Grid subtab - thumbnail gallery of images.

## Purpose
- Quickly browse images as thumbnails.
- Select and tag images for export or reporting.

## Inputs
- Image records and files from the evidence database and case folder.

## Filters and controls
- Uses the main Images tab filters (tags including **Untagged**, source, extension, size, hash match, URL and cache key with their Exclude fields; see the Filters section of [[./Overview|Overview]]).
- Thumbnail grid with checkboxes, selection, and context menu.
- Actions: Export Selected, Tag Selected/Checked, Check Known Hashes, Find Similar, pagination.

## Outputs
- Exported image files saved to disk.
- Tags and hash match results stored in the case database.

## Notes
- Double-click opens a full preview dialog.
- **Find Similar** lists images whose perceptual hash differs from that of the selected image by at most 10 bits. The search compares only images whose hash starts with a similar value (its first 16 bits), so an image that differs in one of these leading bits can be missing from the result. The result opens in the **Similar Images** window: a table with file name, distance in bits and similarity (identical, very similar, similar), nearest image first; the selected image itself is listed too, with distance 0. The table scrolls. A file name that is too long for its column is shortened in the middle; its tooltip shows the whole name. Control characters in a file name (tab, line break) are shown as symbols (␉, ␊). **Copy List** copies all rows to the clipboard (tab-separated).
