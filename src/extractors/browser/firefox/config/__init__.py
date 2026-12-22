"""Firefox browser configuration extractor."""

from .extractor import FirefoxConfigExtractor
from ._parser import parse_firefox_pref_file
from ._search_engines import parse_search_engines

__all__ = [
    "FirefoxConfigExtractor",
    "parse_firefox_pref_file",
    "parse_search_engines",
]
