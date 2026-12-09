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
- Actions: Tag Selected/Checked, Export Selected, Export Clusters CSV, Check Known Hashes, Find Similar (see [Find Similar and Export Selected](#find-similar-and-export-selected)), Compute Missing Hashes (shown only when images have no perceptual hash, see [Images without a perceptual hash](#images-without-a-perceptual-hash)).

## Filters
The filters apply to the Grid and Table views (not to Clusters) and combine with each other. **↻ Reset** clears them all.

- **Tags**: **All tags**, **Untagged** (images without any tag), then the evidence's tags. A tag that is itself named `Untagged` is listed separately with its count and filters as a normal tag.
- **URL** / **Cache Key**: show images with a discovery whose cache URL / cache key contains the text.
- **URL exclude** / **Cache Key exclude**: hide images with any discovery whose cache URL / cache key contains the text, for example `favicon`. Images without a URL / cache key (carved or filesystem images) are kept, so URL `X` and URL exclude `X` together show every image exactly once. URL `cdn` with URL exclude `favicon` shows images from a `cdn` URL, none of whose URLs contains `favicon`.
- The four text fields match one literal substring: ASCII letter case is ignored, `%`, `_` and `\` are ordinary characters, and leading and trailing spaces are ignored. They apply 400 ms after you stop typing; an empty field filters nothing.
- An image found several times (several discoveries) matches URL / Cache Key if **any** discovery matches, and is hidden by an Exclude field if **any** discovery contains the text.

## Images without a perceptual hash
**Find Similar** and **Clusters** compare images by their perceptual hash. An image without one is left out of both. When the evidence has such images, a line above the Grid, Clusters and Table subtabs says how many, next to the button **Compute Missing Hashes**. An image can be without a hash because its copy could not be read as a picture, because it is larger than the pixel limit of the hash, because the extractor that stored it computes none (Media History, Chromium Browser Storage), or because the hash was removed by the upgrade described below.

- **Compute Missing Hashes** computes the hash of each image of the evidence that has none, from its copy in the case folder (the copy the preview shows), with the method the extractors use. An image that has a hash is not changed. The hash is written only when the SHA-256 of the copy is the SHA-256 stored for the image: a later run of an extractor can put another picture at the same path, and an image without a stored SHA-256 cannot be checked.
- It runs on a worker thread; a progress dialog with **Cancel** blocks the window until the run has ended. **Cancel**, or closing the dialog, stops it before the next image: the dialog stays open and says that it is cancelling until the image in work is finished. The hashes computed up to then are kept, and so are those computed before an error.
- When it ends or is cancelled, a message gives the numbers: hashes computed, copies not found in the case folder (or whose path could not be checked), copies that are not the stored picture (their SHA-256 differs, or the image has no SHA-256 to compare), and copies that could not be read, could not be read as a picture or are too large; when it stops with an error, the message names the error. These images stay without a hash. The log of the evidence (`logs/evidence_<id>.log`) gets one line with the numbers in every case. The run is also recorded in the process log of the evidence database (`process_log`, task `compute_missing_phash`) with the same line; a cancelled run or one stopped by an error has exit code 1 there.
- While the evidence is being extracted or ingested, a click on the button shows a message that says so, and nothing is started.
- The count is read with the lists of the filters: when the tab is first shown, after **Check Known Hashes** and after **Compute Missing Hashes**. After an extraction it is read again when the tab of the evidence is opened anew, for example when the case is opened.
- Cases of earlier versions: the Chromium Cache computed its hashes with another method, which cannot be compared with the hashes of the other sources. When the evidence database of such a case is opened, the hashes of the images the Chromium Cache stored first are removed (migration 0018). Click **Compute Missing Hashes** to compute them again. A cluster CSV exported before the upgrade, and a hash copied from the preview before it, hold the old value of such a picture, which cannot be compared with the new one.

## Find Similar and Export Selected
**Find Similar** and **Export Selected** take the selection of the view shown: the Grid, the Table, or the member view of the Clusters subtab (the lower part, filled by a click on a cluster). A selection in another view does not count. Without a selection in the view shown both buttons are off; **Find Similar** is also off when the image it would search for (see below) has no perceptual hash. A new page, a filter change or a click on another cluster empties the selection of its view.

- **Find Similar** searches for the current image of the view shown. In the Table, where several rows can be selected, that is the current row: the row clicked or reached with the keyboard last. When that row is not selected (a Ctrl+click took it out of the selection), **Find Similar** is off. It lists the images whose perceptual hash differs from that of this image by at most 10 bits. Every other image of the evidence whose perceptual hash is 16 hex digits is compared; the filters of the tab do not apply.
- The result opens in the **Similar Images** window. Above the list it names the image searched for: the name shown, its **Original Path** as the Table shows it (the first path on the file system with the number of further paths, `—` when it has none) and its perceptual hash. A name or path of more than 1,000 characters is shown in its field up to that length, followed by a note with its full length; the tooltip of a field shows the first 300 characters in the same way; **Copy List** copies it whole. A line below says with how many other images of the evidence it was compared, and how many were not compared because they have no perceptual hash; the number of images whose hash is not valid (not 16 hex digits) is added when there are some. The header gives the number of results and the threshold.
- The table lists the name shown, distance in bits and similarity (identical, very similar, similar), nearest image first; images with the same distance are listed in the order they were stored. The image searched for is not a row of the table; another image with the same hash is, with distance 0. The table scrolls. A file name that is too long for its column is shortened in the middle; its tooltip shows the whole name. Control characters in a file name (tab, line break) are shown as symbols (␉, ␊). **Copy List** copies the lines that name the image, the count line, the header, the column names and all rows to the clipboard (tab-separated).
- When no image is within 10 bits, a message says so and gives the count line.
- **Export Selected** copies the image selected in the Grid or in the member view of the Clusters subtab, or the rows selected in the Table, into a chosen folder (see [Outputs](#outputs)). It is shown in the Clusters subtab too, beside **Export Clusters CSV**, and copies the member selected in the member view (one image at a time).

## Name shown
A picture is stored once per evidence (one SHA-256), however often it was found. The copy in the case folder keeps the name the first ingestion gave it: a carver names it by its offset (`00123456.jpg`), a browser cache by a part of its hash. The Grid, the Table, the preview, Find Similar, **Export Selected**, the cluster CSV, the **Images** report module and the **Image List** appendix do not show that name but one worked out from all finds of the picture, in this order:

1. **Name on the file system**: the last part of the path that Filesystem Images found it at. Of several paths, the one on the lowest partition, then the first by path; a path whose partition was not recorded comes last.
2. **File name of the cache URL**: the last part of the URL path of a browser cache entry (Chromium cache, Chromium AppCache, Firefox cache, Safari cache), without the query (`?…`) and the fragment (`#…`), as it is written in the URL (`%20` stays `%20`). A URL that does not begin with a scheme followed by `://` (such as `data:` and `blob:`), that has no path, or whose path ends with `/` gives no name. Of several URLs, the first by its text that gives a name.
3. **Name given by the carver**: the last part of the carver's output name. Of several carver finds, the first by carver, offset and output name.
4. **Name of the copy** in the case folder.

The name is worked out each time it is shown and is not stored; the name of the copy in the case folder does not change. So the same picture has the same name, in whichever order the extractors ran, and a case processed before this rule shows it without a new extraction. Favicons, top site thumbnails, album art of Media History, IndexedDB values and Chromium blockfile data that no cache entry names give no name of their own: a picture found only by them keeps the name of its copy. The preview names the origin after the name, for example `Filename: holiday_2019.jpg (name on the file system)`. In the cluster CSV the `filename` column holds the name shown; `rel_path`, `md5` and `sha256` identify the copy. The **Extension** filter still uses the extension of the copy. The notes of the Timeline events of images (`Image: …`) and the images of the **Tag Summary** workbook (XLSX) use the name shown too. The notes are stored when the timeline is built: a timeline built with an earlier version, or before further extractors ran, keeps its notes until it is built again.

## Outputs
- Exported images and cluster CSV files saved to disk. **Export Selected** copies the image selected in the Grid or in the member view of the Clusters subtab, or the rows selected in the Table, into a chosen folder. A copy gets the name shown (see [Name shown](#name-shown)). The name shown keeps its extension when it is, ignoring letter case, the extension of the copy in the case folder or a picture extension (`.jpg`, `.jpeg`, `.jpe`, `.jfif`, `.png`, `.gif`, `.bmp`, `.tif`, `.tiff`, `.webp`, `.avif`, `.heic`, `.heif`, `.ico`). A name whose extension is not a picture extension, and a name without an extension (from a URL such as `/media/ABC`), gets the extension of the copy appended (`thumb.php.jpg`, `ABC.jpg`); where the copy has no extension, a name whose extension is not a picture extension is replaced by the name of the copy; a name that a file in the folder or another selected file has already gets a number (`photo.jpg`, `photo_2.jpg`), and a name that is not usable as a file name is changed. No file in the folder is replaced. The file in the case folder is only read, and the copy keeps its modification time; where the target folder does not take it, the copy stays, and the message says for how many copies the file times could not be set. The message after the export names how many files were written, how many of them under another name, and which files were not found, by the path the case stores for them (by the name shown, or as `image <id>`, of an image that has no path; the first 10, then the number of the others). An error while copying (a folder that cannot be written, a full disk) stops the export: the message names the file and the error, and the copies written before it stay in the folder.
- Tags and hash match results stored in the case database.

## Subtabs
- [[./grid|Grid]] - thumbnail grid with quick review and tagging.
- [[./clusters|Clusters]] - perceptual hash clustering of similar images.
- [[./table|Table]] - sortable table view of image metadata.

## Notes
- Workers extracted to separate module.
