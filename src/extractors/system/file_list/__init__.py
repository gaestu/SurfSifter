"""
File List Extractor - generate the file list of an E01 image.

The file list is generated with SleuthKit fls. SleuthKit is required.

Components:
- SystemFileListExtractor: Main extractor class (registry-discoverable)
- SleuthKitFileListGenerator: Generate file lists from EWF images using fls
- BodyfileParser: Parse SleuthKit bodyfile output
"""

from .extractor import SystemFileListExtractor
from .sleuthkit_generator import GenerationResult, SleuthKitFileListGenerator
from .bodyfile_parser import BodyfileEntry, BodyfileParser

__all__ = [
    'SystemFileListExtractor',
    'SleuthKitFileListGenerator',
    'GenerationResult',
    'BodyfileEntry',
    'BodyfileParser',
]
