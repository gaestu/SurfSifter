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
- Include File Path: Show the path of the copy in the case folder under each thumbnail, as `Copy: foremost/jpg/00123456.jpg`.
- Include URL: Show source URLs under each thumbnail.
- Include Cache Key: Show browser cache keys under each thumbnail.
- Sort By: Order by date or by the name shown in the Images tab (see the Name shown section of the [[features/images/Overview|Images tab]]). Images with the same date are ordered by the name shown, and images with the same name by SHA-256.

## Output
- Image grid with thumbnails and metadata.
- Found by: one line per source, `<extractor>: <fact>`: the path on the evidence for Filesystem Images, the URL of the cache entry for a browser cache, the offset on the evidence (or the output name) for a carver, and the stored URL and, where one is stored, the database path for other sources. The lines come in a fixed order (file system by partition and path, then caches, carvers and other sources, each by extractor and fact), whatever order the extractors ran in. With more than one partition among the images shown, a file system line names the partition: `Filesystem: Backup/holiday_2019.jpg (Partition 1)`.
- A card shows at most 10 source lines and 600 characters of them, then `and 50 more, listed after the images`, because a card taller than a page is left out of the PDF. After the grid, every such picture is listed with its name shown, its MD5 (where known) and all its sources.
- Partition line (`Partition: 1, 2`) per image found by Filesystem Images, only when the images shown come from more than one partition. With one partition the output is unchanged. `Not recorded` stands for an image whose discoveries were all ingested before the partition was recorded.
- Creation Date: for an image that Filesystem Images found on several partitions, the date of its discovery on the lowest partition that has a date; with a partition line the label names it, e.g. `Creation Date (Partition 1)` (#122).

## Notes
- Thumbnails require Pillow; optional `pillow-heif` support is used when installed.
- Source files must resolve under the selected evidence workspace. Missing files, files outside that workspace, unreadable files, and images over the thumbnail pixel safety cap are shown without previews.
- Thumbnail bytes are embedded inline in the appendix output. Cache files under `report_thumbs/` are only a case-local write-through optimization and are not trusted as report-visible evidence.
