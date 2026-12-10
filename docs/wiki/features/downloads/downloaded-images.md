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
