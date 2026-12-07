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
- **Open Image** and a double click open the file with the default program of the workstation only if its type is one that is shown or played (the list is on the Downloaded Files page). An `.svg` file is not opened, because the default program for it is often a browser and the file can hold script; use **Open Containing Folder**.
- Actions: Tag Selected, Export, Check Hashes, Find Similar, Open Folder.

## Outputs
- Exported image copies to a chosen folder (**Export**), named and reported as on the Downloaded Files page: no file in the folder is replaced, and a name that is taken gets a number.
- Tags written to the case database for selected downloads.
- Hash check and similarity results shown in dialogs; thumbnails cached on disk.

## Notes
- v1.12.1: Extracted from downloads/tab.py
