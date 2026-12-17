"""
Shared code of the extractors that ingest pictures (Filesystem Images,
bulk_extractor, SwiftBeaver).

- ``processor``: hashes, perceptual hash and EXIF of each picture, in
  parallel processes
- ``exif``: EXIF metadata
- ``enrichment``: order-independent enrichment via the image_discoveries table
- ``common``: ``extraction_info.json`` of an output folder and the tool
  fields of an image manifest
"""

from .enrichment import ingest_with_enrichment

__all__ = [
    'ingest_with_enrichment',
]
