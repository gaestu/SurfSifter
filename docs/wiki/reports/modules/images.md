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
- Include File Path: Show the path of the copy in the case folder under each thumbnail, as `Copy: 20260301_100000/carved/jpeg/00123456.jpg`.
- Include URL: Show source URLs under each thumbnail.
- Include Cache Key: Show browser cache keys under each thumbnail.
- Sort By: Order by date or by the name shown. The date is the time of the picture (see the Time section of the [[features/images/Overview|Images tab]]); images without a time come last when the newest are first, and first otherwise. Images with the same date are ordered by the name shown, and images with the same name by SHA-256.
- Show Filter Info: Display selected filters below the grid.
- Max Images: Limit the number of images displayed.

## Output
- Image grid with thumbnail, hash values, and the time of the picture with its kind (`Cache entry time (UTC): …` or `File modified time (UTC): …`; a stored time of no known kind, from a database without the finds of the pictures, as `Source Date (UTC): …`); a picture without a time shows none.
- Optional URL and cache key annotations per image.
- Sources: one line per source, `<extractor>: <fact>`. The fact is the path on the evidence for Filesystem Images (`Filesystem: Users/alice/Pictures/holiday_2019.jpg`), the URL of the cache entry for a browser cache (`Chromium Cache: https://cdn.example.com/img/IMG_0042.jpg?w=800`), and the offset on the evidence for a carver (`SwiftBeaver: offset 63209472 (0x3C48000)`), or the carver's output name where no offset was recorded. A picture that Foremost Carver or Scalpel found in a case made by an earlier version keeps its line (`Foremost Carver: offset …`, `Scalpel: offset …`). Other sources (favicons, Media History, IndexedDB) give the stored URL and, where one is stored, the path of the database or folder they were read from. The lines come in a fixed order: file system by partition and path, then the caches, then the carvers, then the other sources, each by extractor and fact. The order in which the extractors ran changes neither the lines nor their order. When the images shown come from more than one partition, a file system line names the partition: `Filesystem: Backup/holiday_2019.jpg (Partition 1)`.
- A card taller than a page would be left out of the PDF, so a card shows its sources, the path of the copy, its URLs and its cache keys only as far as they fit, in that order. The sources take at most 10 entries and 450 characters (about 510 characters of ordinary source lines). All four together take at most 12 entries and 880 characters, where each entry counts 36 characters more than its own width, because its last line can be nearly empty. A card with EXIF lines has 40 characters less for each line, in both limits. A character is counted by its width: a wide letter such as `W` counts about one and a half, a narrow one such as `i` less than half, a character outside ASCII (for example Chinese or an emoji) two, and an ordinary path or URL about 0.9 per character. What does not fit is named on the card: `and 50 more, listed after the images` under the sources, `and 3 more URLs, listed after the images` (`and 1 more URL, …`) and `4 cache keys, listed after the images` under the URLs and cache keys, and a path that is too long ends with `… listed in full after the images`. The order is kept: a URL is not shown without the URLs before it.
- After the grid, every picture with something left off its card is listed with its name shown and its MD5 (where known), followed by all of what was left off: all its sources, the whole path (`Copy:`), all its URLs, all its cache keys. When only sources are listed, the list is headed `Sources of images with long source lists`, as before; otherwise `Sources, paths, URLs and cache keys not shown in full on the cards`, and each part has a label.
- The budget keeps a card lower than a page for the texts and fonts it was measured with. A text of glyphs wider than counted (some Tamil, Malayalam or cuneiform letters, for example) can still make a card too tall, and WeasyPrint would leave it out. So the PDF is checked before it is written: a card that is missing or printed only in part is named, with its MD5, under `Pictures not printed in full` at the end of the PDF, and the processing log has a warning. This applies to every PDF made with WeasyPrint, the appendix included when it is printed with WeasyPrint.
- Partition line (`Partition: 1, 2`) per image found by Filesystem Images, only when the images shown come from more than one partition. With one partition the output is unchanged. `Not recorded` stands for an image whose discoveries were all ingested before the partition was recorded (#122).

## Notes
- Thumbnails require Pillow; optional `pillow-heif` support is used when installed.
- Source files must resolve under the selected evidence workspace. Missing files, files outside that workspace, unreadable files, and images over the thumbnail pixel safety cap are shown without previews.
- Thumbnail bytes are embedded inline in report output; evidence-derived text fields are HTML-escaped during rendering.
- Match list options appear only when hash matches are present.
