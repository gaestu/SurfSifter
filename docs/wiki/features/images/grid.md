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
- **Find Similar** and **Export Selected** take the image selected in the Grid while the Grid is shown; without a selection they are off. **Find Similar** lists the images whose perceptual hash differs from that of the selected image by at most 10 bits, in the **Similar Images** window, which names the selected image above the list. See the Find Similar and Export Selected section of [[./Overview|Overview]].
