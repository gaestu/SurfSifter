# Images (Report Module)

Displays extracted images with hashes, timestamps, and optional file paths.

## Purpose
- Present extracted or carved images in a visual grid.
- Filter by tags or hash matches to focus on relevant images.

## Inputs
- Image artifacts from extractors (cache, carving, filesystem, etc.).
- Hash match lists and image tags.

## Filters and controls
- Title: Optional heading text.
- Tags: Filter by tags (multi-select).
- Hash Match: Filter by hash match list (All, Any Match, or a specific list).
- Include Filename: Show the name of the image under each thumbnail (on by default). It is the name shown in the Images tab, worked out from all finds of the image: the name on the file system, else the file name of the cache URL, else the name the carver gave, else the name of the copy in the case folder (see the Name shown section of the [[features/images/Overview|Images tab]]).
- Include Sources: List the sources of each image under its thumbnail (on by default); a long list follows the grid, see Output.
- Include File Path: Show the path of the copy in the case folder under each thumbnail, as `Copy: foremost/jpg/00123456.jpg`.
- Include URL: Show source URLs under each thumbnail.
- Include Cache Key: Show browser cache keys under each thumbnail.
- Sort By: Order by date or by the name shown. Images with the same date are ordered by the name shown, and images with the same name by SHA-256.
- Show Filter Info: Display selected filters below the grid.
- Max Images: Limit the number of images displayed.

## Output
- Image grid with thumbnail, hash values, and discovery timestamp.
- Optional URL and cache key annotations per image.
- Sources: one line per source, `<extractor>: <fact>`. The fact is the path on the evidence for Filesystem Images (`Filesystem: Users/alice/Pictures/holiday_2019.jpg`), the URL of the cache entry for a browser cache (`Chromium Cache: https://cdn.example.com/img/IMG_0042.jpg?w=800`), and the offset on the evidence for a carver (`Foremost Carver: offset 63209472 (0x3C48000)`), or the carver's output name where no offset was recorded. Other sources (favicons, Media History, IndexedDB) give the stored URL and, where one is stored, the path of the database or folder they were read from. The lines come in a fixed order: file system by partition and path, then the caches, then the carvers, then the other sources, each by extractor and fact. The order in which the extractors ran changes neither the lines nor their order. When the images shown come from more than one partition, a file system line names the partition: `Filesystem: Backup/holiday_2019.jpg (Partition 1)`.
- A picture found at many places: a card that is taller than a page is left out of the PDF, so a card shows at most 10 source lines and 600 characters of them, then `and 50 more, listed after the images`. After the grid, every such picture is listed with its name shown, its MD5 (where known) and all its sources.
- Partition line (`Partition: 1, 2`) per image found by Filesystem Images, only when the images shown come from more than one partition. With one partition the output is unchanged. `Not recorded` stands for an image whose discoveries were all ingested before the partition was recorded (#122).

## Notes
- Thumbnails require Pillow; optional `pillow-heif` support is used when installed.
- Source files must resolve under the selected evidence workspace. Missing files, files outside that workspace, unreadable files, and images over the thumbnail pixel safety cap are shown without previews.
- Thumbnail bytes are embedded inline in report output; evidence-derived text fields are HTML-escaped during rendering.
- Match list options appear only when hash matches are present.
