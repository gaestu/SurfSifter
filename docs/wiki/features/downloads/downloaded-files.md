# Downloaded Files (Subtab)

Downloaded Files subtab - view downloaded non-image files.

## Purpose

- Review downloaded non-image files with key metadata.
- Tag, export, and open downloaded files during analysis.

## Inputs

- Case database downloads table (completed non-image downloads).
- Case downloads folder (stored files).

## Filters and controls

- Filters: file type, domain, and filename search.
- Table view with context menu (open file/folder, copy URL/hash).
- **Open File** and a double click open a file with the default program of the workstation only if its type is one that is shown or played: pictures (`.jpg`, `.jpeg`, `.jpe`, `.jfif`, `.png`, `.gif`, `.bmp`, `.tif`, `.tiff`, `.webp`, `.avif`, `.heic`, `.heif`, `.ico`), video (`.mp4`, `.m4v`, `.webm`, `.mkv`, `.avi`, `.mov`, `.flv`, `.mpg`, `.mpeg`, `.3gp`), audio (`.mp3`, `.wav`, `.ogg`, `.opus`, `.m4a`, `.flac`, `.aac`), `.pdf` and `.txt`. A download keeps the file name of its address, and for many other types the default program runs the file or what it holds (a program, a script, a shortcut, a page with script, a document with macros). For such a file a message says that it is not opened from here; use **Open Containing Folder**. The last extension of the name counts (`photo.jpg.exe` is not a picture), and a file whose name ends in a dot or a space is not opened.
- Actions: Tag Selected, Export to Folder, View Properties, Open Folder.

## Outputs

- Exported file copies to a chosen folder.
- Tags written to the case database for selected downloads.
- Properties dialog for quick review of a file's metadata.

## Notes
