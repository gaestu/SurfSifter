"""
Media extractors - filesystem image analysis.

This module provides extractors for media/image artifacts:
- Filesystem Images: Extract images from evidence filesystem

Pictures from unallocated space are carved by the extractors of
``extractors.carvers`` (SwiftBeaver, bulk_extractor).

Note: _shared.carving/ and image_signatures.py remain at extractors/ root
due to extensive imports across the codebase.

Usage:
    from extractors.media import FilesystemImagesExtractor
"""

from __future__ import annotations

# Import from nested locations within media/
from .filesystem_images import FilesystemImagesExtractor

__all__ = [
    "FilesystemImagesExtractor",
]
