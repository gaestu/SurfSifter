"""Perceptual hash distance helpers used by Find Similar (issue #137)."""
from __future__ import annotations

import random

import pytest

from core.phash import phash_matches, phash_matches_counted, phash_to_int

TARGET = "8f3a5c71d2e4b609"


def test_phash_to_int_valid() -> None:
    assert phash_to_int(TARGET) == 0x8F3A5C71D2E4B609
    assert phash_to_int(TARGET.upper()) == 0x8F3A5C71D2E4B609
    assert phash_to_int("0000000000000000") == 0
    assert phash_to_int("ffffffffffffffff") == 2**64 - 1


@pytest.mark.parametrize(
    "value",
    [
        None,
        "",
        TARGET[:15],
        TARGET + "0",
        "0" + TARGET,  # int(…, 16) would accept it
        " " + TARGET[1:],
        TARGET[1:] + "\n",
        "0x" + TARGET[2:],
        "+" + TARGET[1:],
        "-" + TARGET[1:],
        TARGET[:4] + "_" + TARGET[5:],
        "z" + TARGET[1:],
        "٣" + TARGET[1:],  # Arabic-Indic digit three
        "３" + TARGET[1:],  # fullwidth digit three
        TARGET.encode(),
        0x8F3A5C71D2E4B609,
    ],
)
def test_phash_to_int_rejects(value) -> None:
    assert phash_to_int(value) is None


def test_phash_matches_counts_bits_and_skips_invalid() -> None:
    target = int(TARGET, 16)
    candidates = [
        (1, TARGET),
        (2, f"{target ^ (1 << 63):016x}"),  # leftmost bit
        (3, f"{target ^ 0b111:016x}"),
        (4, f"{target ^ (2**64 - 1):016x}"),  # every bit
        (5, TARGET.upper()),
        (6, "zzzz5c71d2e4b609"),
        (7, None),
        (8, "0" + TARGET),
    ]

    assert phash_matches(target, candidates, 3) == ({1: 0, 2: 1, 3: 3, 5: 0}, 3)
    assert phash_matches(target, candidates, 64) == ({1: 0, 2: 1, 3: 3, 4: 64, 5: 0}, 3)
    assert phash_matches(target, candidates, -1) == ({}, 3)
    assert phash_matches(target, [], 10) == ({}, 0)


def test_phash_matches_against_brute_force() -> None:
    rng = random.Random(137)
    target = rng.getrandbits(64)
    hashes = [f"{target ^ rng.getrandbits(64) & rng.getrandbits(64) & rng.getrandbits(64):016x}" for _ in range(2000)]
    for threshold in (0, 5, 10, 16, 64):
        expected = {
            key: bin(int(phash, 16) ^ target).count("1")
            for key, phash in enumerate(hashes)
            if bin(int(phash, 16) ^ target).count("1") <= threshold
        }
        assert phash_matches(target, enumerate(hashes), threshold) == (expected, 0)


def test_phash_matches_counted_counts_the_hashes_compared() -> None:
    """Find Similar says how many hashes it compared (#165): the valid ones."""
    target = phash_to_int("ffffffffffffffff")
    candidates = iter([(1, "ffffffffffffffff"), (2, "0000000000000000"), (3, "zz"), (4, None), (5, "fffffffffffffffe")])
    assert phash_matches_counted(target, candidates, 1) == ({1: 0, 5: 1}, 3, 2)
    assert phash_matches_counted(target, [], 10) == ({}, 0, 0)
