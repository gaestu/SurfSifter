"""Two evidence paths whose short path hash is equal.

Many output names hold the first hex characters of a hash of the evidence
path. For a test of what happens when two sources get the same name, this
module finds two real paths with the same characters (for eight characters
about 80,000 hashes, a fraction of a second; the result is kept for the
test run).
"""
from __future__ import annotations

import hashlib
from functools import lru_cache
from typing import Tuple

__all__ = ["colliding_paths", "short_hash"]

_MAX_TRIES = 20_000_000


def short_hash(path: str, algorithm: str = "sha256", length: int = 8) -> str:
    """The first ``length`` hex characters of the hash of ``path`` (UTF-8)."""
    return hashlib.new(algorithm, path.encode("utf-8", "surrogatepass")).hexdigest()[:length]


@lru_cache(maxsize=None)
def colliding_paths(template: str, algorithm: str = "sha256", length: int = 8) -> Tuple[str, str]:
    """
    Two paths with the same short hash.

    Args:
        template: A path with ``{n}`` where the two paths may differ, for
            example ``"Users/user{n}/AppData/.../places.sqlite"``. ``{n}`` is
            replaced by a number.
        algorithm: The hash the output name uses (``sha256``, ``md5``, ``sha1``).
        length: How many hex characters the output name keeps.

    Returns:
        Two different paths made from the template, in the order of their
        numbers. The same arguments always give the same two paths.
    """
    if "{n}" not in template:
        raise ValueError("the template needs {n} where the two paths differ")
    seen = {}
    for number in range(_MAX_TRIES):
        path = template.replace("{n}", str(number))
        prefix = short_hash(path, algorithm, length)
        other = seen.get(prefix)
        if other is not None:
            return other, path
        seen[prefix] = path
    raise RuntimeError(f"no two paths with the same {length} characters found")
