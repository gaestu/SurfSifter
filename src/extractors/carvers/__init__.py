"""
Carver extractors - Forensic data carving tools.

This module provides extractors that use external carving tools:
- Bulk Extractor: URL/email/IP discovery and image carving
- SwiftBeaver: Image carving and URL discovery

Note: _shared.carving/ remains at extractors/ root due to extensive imports.

Usage:
    from extractors.carvers import (
        BulkExtractorExtractor,
        SwiftbeaverExtractor,
    )
"""

from __future__ import annotations

# Import from nested locations within carvers/
from .bulk_extractor import BulkExtractorExtractor
from .swiftbeaver import SwiftbeaverExtractor

__all__ = [
    "BulkExtractorExtractor",
    "SwiftbeaverExtractor",
]
