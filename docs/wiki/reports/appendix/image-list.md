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
- Include File Path: Show the image path under each thumbnail.
- Include URL: Show source URLs under each thumbnail.
- Include Cache Key: Show browser cache keys under each thumbnail.
- Sort By: Order by date or filename.

## Output
- Image grid with thumbnails and metadata.
- Partition line (`Partition: 1, 2`) per image found by Filesystem Images, only when the images shown come from more than one partition. With one partition the output is unchanged. `Not recorded` stands for an image whose discoveries were all ingested before the partition was recorded.
- Creation Date: for an image that Filesystem Images found on several partitions, the date of its discovery on the lowest partition that has a date; with a partition line the label names it, e.g. `Creation Date (Partition 1)` (#122).

## Notes
- Thumbnails require Pillow; optional `pillow-heif` support is used when installed.
- Source files must resolve under the selected evidence workspace. Missing files, files outside that workspace, unreadable files, and images over the thumbnail pixel safety cap are shown without previews.
- Thumbnail bytes are embedded inline in the appendix output. Cache files under `report_thumbs/` are only a case-local write-through optimization and are not trusted as report-visible evidence.
