# Images (Tab)

## Purpose
- Review image artifacts extracted from evidence.
- Filter, tag, cluster, and export images for analysis.

## When to use
- When you need to triage large image sets or find related images.
- When checking images against known hash lists.

## Data sources
- Evidence database image tables (including tags and hash matches).
- Case folder image files and thumbnails.

## Key controls
- Filters: tags, source, extension, size, hash match status, URL text, and cache key text, each text field with an Exclude field next to it (see [Filters](#filters)).
- Subtabs: Grid, Clusters, Table views.
- Actions: Tag Selected/Checked, Export Selected, Export Clusters CSV, Check Known Hashes.

## Filters
The filters apply to the Grid and Table views (not to Clusters) and combine with each other. **↻ Reset** clears them all.

- **Tags**: **All tags**, **Untagged** (images without any tag), then the evidence's tags. A tag that is itself named `Untagged` is listed separately with its count and filters as a normal tag.
- **URL** / **Cache Key**: show images with a discovery whose cache URL / cache key contains the text.
- **URL exclude** / **Cache Key exclude**: hide images with any discovery whose cache URL / cache key contains the text, for example `favicon`. Images without a URL / cache key (carved or filesystem images) are kept, so URL `X` and URL exclude `X` together show every image exactly once. URL `cdn` with URL exclude `favicon` shows images from a `cdn` URL, none of whose URLs contains `favicon`.
- The four text fields match one literal substring: ASCII letter case is ignored, `%`, `_` and `\` are ordinary characters, and leading and trailing spaces are ignored. They apply 400 ms after you stop typing; an empty field filters nothing.
- An image found several times (several discoveries) matches URL / Cache Key if **any** discovery matches, and is hidden by an Exclude field if **any** discovery contains the text.

## Name shown
A picture is stored once per evidence (one SHA-256), however often it was found. The copy in the case folder keeps the name the first ingestion gave it: a carver names it by its offset (`00123456.jpg`), a browser cache by a part of its hash. The Grid, the Table, the preview, Find Similar, **Export Selected**, the cluster CSV, the **Images** report module and the **Image List** appendix do not show that name but one worked out from all finds of the picture, in this order:

1. **Name on the file system**: the last part of the path that Filesystem Images found it at. Of several paths, the one on the lowest partition, then the first by path; a path whose partition was not recorded comes last.
2. **File name of the cache URL**: the last part of the URL path of a browser cache entry (Chromium cache, Chromium AppCache, Firefox cache, Safari cache), without the query (`?…`) and the fragment (`#…`), as it is written in the URL (`%20` stays `%20`). A URL that does not begin with a scheme followed by `://` (such as `data:` and `blob:`), that has no path, or whose path ends with `/` gives no name. Of several URLs, the first by its text that gives a name.
3. **Name given by the carver**: the last part of the carver's output name. Of several carver finds, the first by carver, offset and output name.
4. **Name of the copy** in the case folder.

The name is worked out each time it is shown and is not stored; the name of the copy in the case folder does not change. So the same picture has the same name, in whichever order the extractors ran, and a case processed before this rule shows it without a new extraction. Favicons, top site thumbnails, album art of Media History, IndexedDB values and Chromium blockfile data that no cache entry names give no name of their own: a picture found only by them keeps the name of its copy. The preview names the origin after the name, for example `Filename: holiday_2019.jpg (name on the file system)`. In the cluster CSV the `filename` column holds the name shown; `rel_path`, `md5` and `sha256` identify the copy. The **Extension** filter still uses the extension of the copy. Two places still show the name of the copy in the case folder: the notes of the Timeline events of images (`Image: …`, `Image discovered by …: …`, `Image cached: …`, `File modified: …`) and the **Tag Summary** workbook (XLSX).

## Outputs
- Exported images and cluster CSV files saved to disk. **Export Selected** copies the images selected in the Grid into a chosen folder. A copy gets the name shown (see [Name shown](#name-shown)). The name shown keeps its extension when it is, ignoring letter case, the extension of the copy in the case folder or a picture extension (`.jpg`, `.jpeg`, `.jpe`, `.jfif`, `.png`, `.gif`, `.bmp`, `.tif`, `.tiff`, `.webp`, `.avif`, `.heic`, `.heif`, `.ico`). A name whose extension is not a picture extension, and a name without an extension (from a URL such as `/media/ABC`), gets the extension of the copy appended (`thumb.php.jpg`, `ABC.jpg`); where the copy has no extension, a name whose extension is not a picture extension is replaced by the name of the copy; a name that a file in the folder or another selected file has already gets a number (`photo.jpg`, `photo_2.jpg`), and a name that is not usable as a file name is changed. No file in the folder is replaced. The file in the case folder is only read, and the copy keeps its modification time; where the target folder does not take it, the copy stays, and the message says for how many copies the file times could not be set. The message after the export names how many files were written, how many of them under another name, and which files were not found, by the path the case stores for them (by the name shown, or as `image <id>`, of an image that has no path; the first 10, then the number of the others). An error while copying (a folder that cannot be written, a full disk) stops the export: the message names the file and the error, and the copies written before it stay in the folder.
- Tags and hash match results stored in the case database.

## Subtabs
- [[./grid|Grid]] - thumbnail grid with quick review and tagging.
- [[./clusters|Clusters]] - perceptual hash clustering of similar images.
- [[./table|Table]] - sortable table view of image metadata.

## Notes
- Workers extracted to separate module.
