"""Limit the browsers a Chromium extractor run searches, for tests whose subject is not the browser coverage.

Why this exists: since #162 a browser extractor has no options and always
searches every browser it knows. A Chromium Cache run with all 22 Chromium
browsers has about 3,900 patterns per partition (disk cache and Service
Worker CacheStorage); Chromium Extensions has many too. Until #225 every
pattern was a search of its own, and on a folder (``MountedFS``,
``PartitionFS``) ``iter_paths`` walks the whole folder for it, which cost 10
to 20 s per run. Since #225 a run searches a partition once for all patterns
(``search_paths``), so the cost is gone; a test that names one browser still
says what it is about and has a short run log. A test of partitions,
cancelling, manifests, folder ids or failed reads does not need all browsers,
and before #162 it named one browser in ``config["browsers"]``.
``search_only`` does that now, visibly, through ``monkeypatch``, so it is
undone after the test (or after the ``with`` block of
``pytest.MonkeyPatch.context()``).

The tests of the browser coverage must not use it: every browser and every
CacheStorage folder is found (test_cache_storage_every_browser.py,
test_browser_runs_without_options.py), test_many_browsers_discovery.py,
test_chromium_fork_roots.py.

The patch names the attribute the extractor itself reads, with
``monkeypatch.setattr`` and ``raising=True``: if that name is gone the test
fails instead of silently searching all browsers again.
"""

from __future__ import annotations

import importlib
from typing import Iterable

import pytest

# extractor name -> (module, attribute the run reads)
# cache_simple calls the module-level get_all_browsers() it imported;
# chromium_extensions reads its class attribute SUPPORTED_BROWSERS.
_BROWSER_LIST_OF = {
    "cache_simple": ("extractors.browser.chromium.cache.extractor", "get_all_browsers"),
    "chromium_extensions": ("extractors.browser.chromium.extensions.extractor", "ChromiumExtensionsExtractor"),
}

# The extractors search_only knows; another name raises KeyError.
LIMITABLE = frozenset(_BROWSER_LIST_OF)


def search_only(
    monkeypatch: pytest.MonkeyPatch,
    extractor_name: str,
    browsers: Iterable[str] = ("chrome",),
) -> None:
    """Make the runs of ``extractor_name`` search only ``browsers``.

    Embedded roots (EBWebView, CEF) are found by their own search and are not
    limited by this.
    """
    module_name, attribute = _BROWSER_LIST_OF[extractor_name]
    module = importlib.import_module(module_name)
    names = list(browsers)
    if attribute == "get_all_browsers":
        monkeypatch.setattr(module, attribute, lambda: list(names), raising=True)
        return
    cls = getattr(module, attribute)
    # setattr would also accept an attribute inherited from a base class
    assert "SUPPORTED_BROWSERS" in vars(cls), f"{attribute} no longer has SUPPORTED_BROWSERS"
    monkeypatch.setattr(cls, "SUPPORTED_BROWSERS", names, raising=True)
