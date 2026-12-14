# Downloaded Images (Subtab)

Downloaded Images subtab - view downloaded image files with thumbnails.

## Purpose
- Review downloaded image files with thumbnails.
- Tag, export, and analyze images (hash checks and similarity).

## Inputs
- Case database downloads table (completed image downloads).
- Case downloads folder and thumbnail cache.

## Filters and controls
- Filters: domain and filename search.
- Thumbnail grid with multi-select (double-click to open).
- Every completed image download of the list has an item in the grid. The list holds at most 500 downloads, the most recently queued first. The status line names the number of items, `N images downloaded`; when the filters or the limit of the list leave out completed image downloads of the evidence, it reads `Showing N of M images downloaded`, where M counts every completed image download of the evidence.
- A download without a thumbnail shows the placeholder **No Preview**, the words of the report modules. The first line of its tooltip says why:
  - `No Preview: the file is missing`: there is no file at the path the download records for it;
  - `No Preview: the file could not be read (…)`: opening or reading the file failed with an error of the operating system, named in the brackets (for example `Permission denied`);
  - `No Preview: the file could not be shown as a picture`: the file is there, but no picture could be made of it, for example a web page saved under a picture name or a format that cannot be decoded, or a picture that is too large or of a kind the thumbnail cannot be made from;
  - `No Preview: no file is recorded for this download`: the download records no path for its file;
  - for a failure that is not one of the file, its own reason: the thumbnail folder of the evidence could not be determined, the thumbnail could not be written to the thumbnail folder, or no thumbnail could be made (the last two with the error, where there is one).

  A cut-off picture has this placeholder or a thumbnail. Pillow decides it by one setting of the whole program (`ImageFile.LOAD_TRUNCATED_IMAGES`), and WeasyPrint switches it on when it is loaded, which happens when the Reports tab is built. With the setting off, a cut-off picture has the placeholder. With the setting on, it has a thumbnail that shows the part Pillow could decode and fills the rest with one colour (grey or black); a picture that ends before its picture data begins (cut off inside its header, for example) still has the placeholder, and one that ends just after that has a thumbnail of one colour only. With the setting on, a picture whose data Pillow cannot decode gets such a thumbnail too, where it has the placeholder with the setting off.

  The next line, `File:`, names the path the download records for its file (relative to the case folder); a download without a recorded file has no such line. The lines of every item follow. The item has the check box, the selection, the context menu and the mark `not verified` (see below) under the placeholder.
- On an item with the placeholder, **Open Image**, the double click and **Find Similar** open or compare nothing and say in a message that no preview could be made of the download, and why. **Copy Source URL**, **Copy SHA256**, **Tag Selected** and **Check Hashes**, which compares the stored hashes, work as on every item. **Export** copies the file when it is there and names a missing file in its message, as for every item; when the file of a selected download cannot be checked (an error other than a missing file, for example a folder without permission), it names that file with the error and exports nothing. **Open Containing Folder** opens the folder of the file when the file is there; on every item it says in a message when the file is missing, when its path could not be checked (with the error) or when no file is recorded for the download.
- A picture downloaded in a run that did not verify TLS certificates (**Do not verify TLS certificates** in the download dialog) has the text `not verified` under its thumbnail, in red; while the picture is selected, in the colour the style gives the text of a selected item. Its tooltip has, after the `URL:` line, the line `TLS: not verified` and the sentence "Downloaded without verifying the TLS certificate: the file may not come from the host in the URL.", the tooltip of the **TLS** column of [[./downloaded-files|Downloaded Files]]. A picture recorded as verified, or one without a recorded value (downloaded before this was recorded), has no text under its thumbnail and no such lines in its tooltip. See Certificates in the [[./Overview|Downloads overview]].
- **Open Image** and a double click open the file with the default program of the workstation only if its type is one that is shown or played (the list is on the Downloaded Files page). An `.svg` file is not opened, because the default program for it is often a browser and the file can hold script; use **Open Containing Folder**.
- Actions: Tag Selected, Export, Check Hashes, Find Similar, Open Folder.
- **Find Similar** takes the one checked image (with more than one checked, a message asks for one) and compares it with every other completed image download of the evidence whose perceptual hash is 16 hex digits; the filters of the subtab do not apply. A download with the same hash is listed with distance 0. The result opens in the **Similar Images** window, the same window as in the Images tab: it names the image searched for (file name, or the URL when the download has no file name; URL; path of the copy in the case folder; perceptual hash; a file name, URL or path of more than 1,000 characters is shown in its field up to that length, followed by a note with its full length, the tooltip of a field shows the first 300 characters in the same way, and **Copy List** copies it whole), says with how many other downloaded images of the evidence it was compared and how many were not compared because they have no perceptual hash (and how many have a hash that is not valid, when there are some), and lists the downloads within 10 bits, nearest first; downloads with the same distance are listed in the order they were stored. The selected image is not a row of the list. When no download is within 10 bits, a message says so and gives the same numbers.

## Outputs
- Exported image copies to a chosen folder (**Export**), named and reported as on the Downloaded Files page: no file in the folder is replaced, and a name that is taken gets a number.
- Tags written to the case database for selected downloads.
- Hash check and similarity results shown in dialogs; thumbnails cached on disk.

## Notes
- v1.12.1: Extracted from downloads/tab.py
