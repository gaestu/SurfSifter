"""The settings of SwiftBeaver when none are set: read by the extractor and by its settings widget."""
from __future__ import annotations

IMAGE_TYPES = ("jpeg", "png", "gif", "webp", "bmp", "tiff", "heic", "ico")
SCAN_URLS = True
MIN_SIZE_BYTES = 4096  # 4 KB
# What an ingestion imports of the output
IMPORT_IMAGES = True
IMPORT_URLS = True
