# Table (Subtab)

Table subtab - sortable table view of image metadata.

## Purpose
- Review images in a detailed table format.
- Select, tag, and export images with metadata visible.

## Inputs
- Image records and files from the evidence database and case folder.

## Filters and controls
- Uses the main Images tab filters (tags including **Untagged**, source, extension, size, hash match, URL and cache key with their Exclude fields; see the Filters section of [[./Overview|Overview]]).
- Table view with selection, context menu, and double-click preview.
- Actions: Export Selected, Tag Selected/Checked, Check Known Hashes, Find Similar, pagination.

## Outputs
- Exported image files saved to disk.
- Tags and hash match results stored in the case database.

## Notes
- **Filename** is the name shown (see the Name shown section of [[./Overview|Overview]]); where the copy in the case folder has another name, the tooltip names it too (`Copy in the case folder: 00123456.jpg`). **Original Path** is the first path on the file system, by partition and path, with the number of further paths: `Backup/IMG_7.jpg (+1 more)`.
- **Find Similar** and **Export Selected** take the selection of the Table while the Table is shown; without a selected row they are off. **Find Similar** searches for the current row (the row clicked or reached with the keyboard last, if it is selected), **Export Selected** copies all selected rows. See the Find Similar and Export Selected section of [[./Overview|Overview]].
- A click on a column header sorts all images of the filter, not only the page shown, and goes back to the first page. **Filename** and **Original Path** sort without regard to the letter case of A to Z first, then by the exact text; **Sources** sorts by the number of extractors that found the image. Images with the same value keep a fixed order (by image id), so a page never repeats or skips an image.
