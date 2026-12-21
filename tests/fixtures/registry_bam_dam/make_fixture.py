"""Make the hives of the registry tests:

- ``bam_dam_SYSTEM.hive``, the SYSTEM hive of the BAM/DAM tests (#19),
  filled by ``fill_hive.pl``;
- ``registry_names.hive``, the hive of the tests of names with letters above
  U+007F (#213), filled by ``fill_names_hive.pl``;
- ``registry_values.hive``, the hive of the tests of values that regipy cuts
  unless it is called with ``trim_values=False`` (#219), filled by
  ``fill_values_hive.pl``;
- ``time_zone_SYSTEM.hive`` and ``time_zone_SOFTWARE.hive``, the hives of the
  tests of network profile times in local time (#187), filled by
  ``fill_time_zone_hives.pl``;
- ``registry_inline.hive``, the hive of the tests of data of at most 4 bytes
  that the hive keeps in the value record itself (#244), filled by
  ``fill_inline_hive.pl``;
- ``shimcache_SYSTEM.hive``, the SYSTEM hive of the AppCompatCache tests
  (#18), and ``shellbags_USER.hive``, the hive of the Shellbags tests (#17).
  Their value data is built in Python (``tests/fixtures/registry_artifacts.py``,
  which also lists what each hive holds); this script writes it as a
  specification that ``fill_from_spec.pl`` puts into the hive.

The tests read the committed hives with regipy and need nothing of this. Only
making the hives again needs Perl with ``Win::Hivex`` (the Perl binding of
hivex; Debian/Ubuntu: ``libwin-hivex-perl``) and runs:

    python tests/fixtures/registry_bam_dam/make_fixture.py

1. This script writes an empty hive: a regf base block and one hbin with the
   root key and its security record. The time of the root key is fixed, and
   hivex gives every key it adds that time, so the keys' times are known.
2. The Perl script adds the keys and values with hivex. What a hive holds,
   and why, is listed there.
3. For ``registry_names.hive`` this script then makes two names unreadable:
   hivex cannot write a name that is not valid UTF-16, so the names written
   with ``XЖQ`` get a lone high surrogate (``00 D8``) in place of ``Ж``. The
   hash of the key name in its parent's list is left as hivex wrote it.

Everything in the hives is made up: SIDs, names and times.
"""
from __future__ import annotations

import struct
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
HIVE = HERE / "bam_dam_SYSTEM.hive"
FILL = HERE / "fill_hive.pl"
NAMES_HIVE = HERE / "registry_names.hive"
NAMES_FILL = HERE / "fill_names_hive.pl"
VALUES_HIVE = HERE / "registry_values.hive"
VALUES_FILL = HERE / "fill_values_hive.pl"
TZ_SYSTEM_HIVE = HERE / "time_zone_SYSTEM.hive"
TZ_SOFTWARE_HIVE = HERE / "time_zone_SOFTWARE.hive"
TZ_FILL = HERE / "fill_time_zone_hives.pl"
INLINE_HIVE = HERE / "registry_inline.hive"
INLINE_FILL = HERE / "fill_inline_hive.pl"
SHIMCACHE_HIVE = HERE / "shimcache_SYSTEM.hive"
SHELLBAGS_HIVE = HERE / "shellbags_USER.hive"
SPEC_FILL = HERE / "fill_from_spec.pl"

# Written as UTF-16 by fill_names_hive.pl; the 2 bytes of the middle
# character become a lone high surrogate
BROKEN_NAME = "XЖQ".encode("utf-16-le")
BROKEN_COUNT = 2  # a value name and a key name
LONE_SURROGATE = b"\x00\xd8"

HBIN_SIZE = 4096
ROOT_OFFSET = 0x20  # relative to the first hbin
# 2022-06-18 04:26:40 UTC; hivex gives the keys it adds the time of the root
ROOT_FILETIME = 133000000000000000


def cell(payload: bytes) -> bytes:
    """A used cell: negative size, payload, padded to 8 bytes."""
    size = (4 + len(payload) + 7) & ~7
    return struct.pack("<i", -size) + payload + bytes(size - 4 - len(payload))


def root_nk(sk_offset: int) -> bytes:
    name = b"ROOT"
    return (
        b"nk"
        + struct.pack("<H", 0x2C)  # KEY_HIVE_ENTRY | KEY_NO_DELETE | KEY_COMP_NAME
        + struct.pack("<Q", ROOT_FILETIME)
        + struct.pack("<I", 0)  # access bits
        + struct.pack("<I", 0)  # parent
        + struct.pack("<II", 0, 0)  # subkeys, volatile subkeys
        + struct.pack("<II", 0xFFFFFFFF, 0xFFFFFFFF)  # subkey lists
        + struct.pack("<I", 0)  # values
        + struct.pack("<I", 0xFFFFFFFF)  # value list
        + struct.pack("<I", sk_offset)
        + struct.pack("<I", 0xFFFFFFFF)  # class name
        + struct.pack("<IIIII", 0, 0, 0, 0, 0)  # max lengths, work var
        + struct.pack("<HH", len(name), 0)
        + name
    )


def empty_hive(file_name: str = "SYSTEM") -> bytes:
    sk_offset = ROOT_OFFSET + len(cell(root_nk(0)))
    # Self-relative security descriptor with an empty DACL
    dacl = struct.pack("<BBHHH", 2, 0, 8, 0, 0)
    descriptor = struct.pack("<BBHIIII", 1, 0, 0x8004, 0, 0, 0, 20) + dacl
    sk = (
        b"sk" + struct.pack("<H", 0)
        + struct.pack("<II", sk_offset, sk_offset)  # flink, blink: itself
        + struct.pack("<II", 1, len(descriptor))  # reference count, size
        + descriptor
    )
    cells = cell(root_nk(sk_offset)) + cell(sk)
    free = HBIN_SIZE - 0x20 - len(cells)
    hbin = (
        b"hbin" + struct.pack("<II", 0, HBIN_SIZE) + bytes(8)
        + struct.pack("<Q", 0) + struct.pack("<I", 0)
        + cells + struct.pack("<i", free) + bytes(free - 4)
    )
    assert len(hbin) == HBIN_SIZE

    base = bytearray(4096)
    base[0:4] = b"regf"
    struct.pack_into("<II", base, 4, 1, 1)  # sequence numbers
    struct.pack_into("<Q", base, 12, ROOT_FILETIME)
    struct.pack_into("<IIII", base, 20, 1, 3, 0, 1)  # version 1.3, primary, direct memory load
    struct.pack_into("<II", base, 36, ROOT_OFFSET, HBIN_SIZE)
    struct.pack_into("<I", base, 44, 1)  # clustering factor
    name = file_name.encode("utf-16-le")
    base[48:48 + len(name)] = name
    checksum = 0
    for offset in range(0, 0x1FC, 4):
        checksum ^= struct.unpack_from("<I", base, offset)[0]
    struct.pack_into("<I", base, 0x1FC, checksum)
    return bytes(base) + hbin


def break_names(hive: Path) -> None:
    """Put a lone high surrogate in place of the middle character of every
    name written as ``XЖQ``."""
    data = bytearray(hive.read_bytes())
    assert data.count(BROKEN_NAME) == BROKEN_COUNT, data.count(BROKEN_NAME)
    position = data.find(BROKEN_NAME)
    while position != -1:
        data[position + 2:position + 4] = LONE_SURROGATE
        position = data.find(BROKEN_NAME, position + 1)
    hive.write_bytes(bytes(data))


def _registry_artifacts():
    """``tests/fixtures/registry_artifacts.py``, loaded by its path (this
    script runs on its own, outside the test packages)."""
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "registry_artifacts", HERE.parent / "registry_artifacts.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def fill_from_spec(hive: Path, file_name: str, spec, artifacts) -> None:
    """An empty hive filled with the keys and values of ``spec``."""
    import tempfile

    hive.write_bytes(empty_hive(file_name))
    with tempfile.TemporaryDirectory() as folder:
        spec_file = Path(folder) / "spec.txt"
        spec_file.write_text(artifacts.spec_lines(spec), encoding="utf-8")
        subprocess.run(["perl", str(SPEC_FILL), str(hive), str(spec_file)], check=True)
    print(f"{hive}: {hive.stat().st_size} bytes")


def main() -> int:
    HIVE.write_bytes(empty_hive())
    subprocess.run(["perl", str(FILL), str(HIVE)], check=True)
    print(f"{HIVE}: {HIVE.stat().st_size} bytes")

    NAMES_HIVE.write_bytes(empty_hive("NAMES"))
    subprocess.run(["perl", str(NAMES_FILL), str(NAMES_HIVE)], check=True)
    break_names(NAMES_HIVE)
    print(f"{NAMES_HIVE}: {NAMES_HIVE.stat().st_size} bytes")

    VALUES_HIVE.write_bytes(empty_hive("VALUES"))
    subprocess.run(["perl", str(VALUES_FILL), str(VALUES_HIVE)], check=True)
    print(f"{VALUES_HIVE}: {VALUES_HIVE.stat().st_size} bytes")

    TZ_SYSTEM_HIVE.write_bytes(empty_hive("SYSTEM"))
    TZ_SOFTWARE_HIVE.write_bytes(empty_hive("SOFTWARE"))
    subprocess.run(
        ["perl", str(TZ_FILL), str(TZ_SYSTEM_HIVE), str(TZ_SOFTWARE_HIVE)],
        check=True,
    )
    for hive in (TZ_SYSTEM_HIVE, TZ_SOFTWARE_HIVE):
        print(f"{hive}: {hive.stat().st_size} bytes")

    INLINE_HIVE.write_bytes(empty_hive("INLINE"))
    subprocess.run(["perl", str(INLINE_FILL), str(INLINE_HIVE)], check=True)
    print(f"{INLINE_HIVE}: {INLINE_HIVE.stat().st_size} bytes")

    artifacts = _registry_artifacts()
    fill_from_spec(SHIMCACHE_HIVE, "SYSTEM", artifacts.shimcache_hive_spec(), artifacts)
    fill_from_spec(SHELLBAGS_HIVE, "USER", artifacts.shellbags_hive_spec(), artifacts)
    return 0


if __name__ == "__main__":
    sys.exit(main())
