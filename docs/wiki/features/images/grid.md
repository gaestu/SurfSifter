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
- The tooltip of a thumbnail starts with the name shown (see the Name shown section of [[./Overview|Overview]]) and lists the first path on the file system, by partition and path, with the number of further paths: `Backup/IMG_7.jpg (+1 more)`.
- Double-click opens a full preview dialog.
- **Open in External Viewer** in the preview hands the file to the default program of the workstation only if its name ends in a type that is shown or played (pictures such as `.jpg`, `.png`, `.gif`, `.webp` and `.heic`, video, audio, `.pdf` and `.txt`; the list is on the Downloaded Files page of the Download tab). An image that was found by its content keeps the name it has in the evidence, so the program that opens it is the one for that name (a picture named `x.txt` opens in the text editor); with any other ending (also `.svg`) a message says that the file is not opened from here. **Reveal in case folder** shows the folder that holds it.
- **Find Similar** lists images whose perceptual hash differs from that of the selected image by at most 10 bits. Every image of the evidence that has a perceptual hash is compared. The result opens in the **Similar Images** window: a table with the name shown, distance in bits and similarity (identical, very similar, similar), nearest image first; images with the same distance are listed in the order they were stored. The selected image itself is listed too, with distance 0. The table scrolls. A file name that is too long for its column is shortened in the middle; its tooltip shows the whole name. Control characters in a file name (tab, line break) are shown as symbols (␉, ␊). **Copy List** copies all rows to the clipboard (tab-separated).
