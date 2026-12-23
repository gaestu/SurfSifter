"""Domain and scheme of a URL of an evidence, for the URL list."""
from __future__ import annotations

from typing import Optional, Tuple
from urllib.parse import urlparse

__all__ = ["domain_and_scheme"]


def domain_and_scheme(url: str) -> Tuple[Optional[str], Optional[str]]:
    """Domain and scheme of a URL; (None, None) for one that is malformed
    ("http://[x"): the URL is stored all the same."""
    try:
        parsed = urlparse(url)
    except ValueError:
        return None, None
    return parsed.netloc or None, parsed.scheme or None
