# Image List (Appendix Module)

Shows a grid of images as appendix content with tag and hash match filters.

## Purpose
- Provide an appendix of images relevant to the case.
- Filter by tags or hash match lists.

## Inputs
- Image artifacts from extractors.
- Image tags and hash match lists.

## Filters and controls
- Tags: Multi-select tag filter.
- Hash Matches: Multi-select match list filter.
- Filter Mode: OR (any tag or match) or AND (must have both).
- Include File Path: Show the path of the copy in the case folder under each thumbnail, as `Copy: 20260301_100000/carved/jpeg/00123456.jpg`.
- Include URL: Show source URLs under each thumbnail.
- Include Cache Key: Show browser cache keys under each thumbnail.
- Sort By: Order by date or by the name shown in the Images tab (see the Name shown section of the [[features/images/Overview|Images tab]]). The date is the time of the picture (see the Time section of the Images tab); images without a time come last when the newest are first, and first otherwise. Images with the same date are ordered by the name shown, and images with the same name by SHA-256.

## Output
- Image grid with thumbnails and metadata.
- Found by: one line per source, `<extractor>: <fact>`: the path on the evidence for Filesystem Images, the URL of the cache entry for a browser cache, the offset on the evidence (or the output name) for a carver, and the stored URL and, where one is stored, the database path for other sources. The lines come in a fixed order (file system by partition and path, then caches, carvers and other sources, each by extractor and fact), whatever order the extractors ran in. With more than one partition among the images shown, a file system line names the partition: `Filesystem: Backup/holiday_2019.jpg (Partition 1)`.
- A card taller than a page would be left out of the PDF, so a card shows its sources (**Found by**), the path of the copy, its URLs and its cache keys only as far as they fit, in that order. The sources take at most 10 entries and 600 characters (about 680 characters of ordinary source lines). All four together take at most 16 entries and 1,200 characters, where each entry counts 42 characters more than its own width, because its last line can be nearly empty. A character is counted by its width: a wide letter such as `W` counts about one and a half, a narrow one such as `i` less than half, a character outside ASCII (for example Chinese or an emoji) two, and an ordinary path or URL about 0.9 per character. What does not fit is named on the card: `and 50 more, listed after the images` under the sources, `and 3 more URLs, listed after the images` (`and 1 more URL, …`) and `4 cache keys, listed after the images` under the URLs and cache keys, and a path that is too long ends with `… listed in full after the images`. The order is kept: a URL is not shown without the URLs before it.
- After the grid, every picture with something left off its card is listed with its name shown and its MD5 (where known), followed by all of what was left off: all its sources, the whole path (`Copy:`), all its URLs, all its cache keys. When only sources are listed, the list is headed `Sources of images with long source lists`, as before; otherwise `Sources, paths, URLs and cache keys not shown in full on the cards`, and each part has a label.
- The budget keeps a card lower than a page for the texts and fonts it was measured with. A text of glyphs wider than counted (some Tamil, Malayalam or cuneiform letters, for example) can still make a card too tall, and WeasyPrint would leave it out. So the PDF is checked before it is written: a card that is missing or printed only in part is named, with its MD5, under `Pictures not printed in full` at the end of the PDF, and the processing log has a warning. This applies to every PDF made with WeasyPrint; when no supported Chrome is found the appendix is printed with WeasyPrint.
- Partition line (`Partition: 1, 2`) per image found by Filesystem Images, only when the images shown come from more than one partition. With one partition the output is unchanged. `Not recorded` stands for an image whose discoveries were all ingested before the partition was recorded.
- Time: the time of the picture with its kind as label, `Cache entry time (UTC)` or `File modified time (UTC)` (#193, #194); a picture without a time shows none. A database without the finds of the pictures shows the stored time as `Source Date (UTC)`. The former `Creation Date` label is gone: it read file system dates that no extractor stored.

## Notes
- Thumbnails require Pillow; optional `pillow-heif` support is used when installed.
- Source files must resolve under the selected evidence workspace. Missing files, files outside that workspace, unreadable files, and images over the thumbnail pixel safety cap are shown without previews.
- Thumbnail bytes are embedded inline in the appendix output. Cache files under `report_thumbs/` are only a case-local write-through optimization and are not trusted as report-visible evidence.
