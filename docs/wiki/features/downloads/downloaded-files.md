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
- **TLS** column: whether the run of the download verified TLS certificates: `verified`, `not verified` (in red; the file may not come from the host in the URL), or `–` for a download made before this was recorded. **View Properties** shows the same as `TLS: ...`. It is the setting of the run, so a file from an `http://` address (no certificate), or one redirected to one, is also `verified` in a run that verifies; the tooltip of the column header says so. See Certificates in the [[./Overview|Downloads overview]].
- **Open File** and a double click open a file with the default program of the workstation only if its type is one that is shown or played: pictures (`.jpg`, `.jpeg`, `.jpe`, `.jfif`, `.png`, `.gif`, `.bmp`, `.tif`, `.tiff`, `.webp`, `.avif`, `.heic`, `.heif`, `.ico`), video (`.mp4`, `.m4v`, `.webm`, `.mkv`, `.avi`, `.mov`, `.flv`, `.mpg`, `.mpeg`, `.3gp`), audio (`.mp3`, `.wav`, `.ogg`, `.opus`, `.m4a`, `.flac`, `.aac`), `.pdf` and `.txt`. A download keeps the file name of its address, and for many other types the default program runs the file or what it holds (a program, a script, a shortcut, a page with script, a document with macros). For such a file a message says that it is not opened from here; use **Open Containing Folder**. The last extension of the name counts (`photo.jpg.exe` is not a picture), and a file whose name ends in a dot or a space is not opened.
- Actions: Tag Selected, Export to Folder, View Properties, Open Folder.

## Outputs

- Exported file copies to a chosen folder (**Export to Folder**). A copy keeps the name of the file; a name that a file in the folder or another selected file has already gets a number (`photo.jpg`, `photo_2.jpg`), and a name that is not usable as a file name is changed. No file in the folder is replaced. The file in the case folder is only read, and the copy keeps its modification time; where the target folder does not take it, the copy stays, and the message says for how many copies the file times could not be set. The message after the export names how many files were written, how many of them under another name, and which files were not found, by the path the case stores for them (by the file name or URL of a row that has no path; the first 10, then the number of the others). An error while copying (a folder that cannot be written, a full disk) stops the export: the message names the file and the error, and the copies written before it stay in the folder.
- Tags written to the case database for selected downloads.
- Properties dialog for quick review of a file's metadata.

## Notes
