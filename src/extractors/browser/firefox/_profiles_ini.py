"""
Reader for the INI files of Firefox: profiles.ini, installs.ini and
compatibility.ini (#6).

The files are read by the rules of Firefox's own parser (``nsINIParser``), not
with ``configparser``: that one lower-cases the keys and rejects a file in
which a section or a key is given twice, which Firefox reads.

No package imports here: the module is used by the search of every Firefox
extractor and by the Firefox Profiles extractor.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Dict, List, Tuple

# Larger files are not read. profiles.ini has a few lines per profile.
MAX_INI_BYTES = 1024 * 1024

_LINE_ENDS = re.compile(r"[\r\n]+")
_BLANKS = " \t"


@dataclass
class IniFile:
    """
    The content of an INI file.

    Attributes:
        sections: Section name -> key -> value, in the order of the file.
            Names are as written: Firefox compares them with their case.
        ignored: The lines Firefox does not use (line number, text): a line
            before the first section, without ``=``, or a section that is
            not closed, with everything up to the next section
    """

    sections: Dict[str, Dict[str, str]] = field(default_factory=dict)
    ignored: List[Tuple[int, str]] = field(default_factory=list)


def decode_ini(content: bytes) -> str:
    """The text of an INI file: UTF-8, or UTF-16LE with its byte order mark."""
    if content.startswith(b"\xff\xfe"):
        return content[2:].decode("utf-16-le", errors="replace")
    if content.startswith(b"\xef\xbb\xbf"):
        content = content[3:]
    return content.decode("utf-8", errors="replace")


def parse_ini(content: bytes) -> IniFile:
    """
    Read an INI file as Firefox does.

    - A line that starts with ``#`` or ``;`` is a comment.
    - Blanks and tabs in front of a line are skipped; nothing else is cut off,
      so a value keeps its blanks at the end.
    - The key ends at the first ``=``. Keys and sections keep their case.
    - A section given twice is one section, and of a key given twice the last
      value counts.
    - A section header that is not closed or has text behind it is not valid:
      the lines below it are not used, up to the next header.
    """
    result = IniFile()
    section = None
    text = decode_ini(content)
    # Firefox works with C strings: a zero byte ends the file
    text = text.split("\x00", 1)[0]
    number = 1
    position = 0
    for end in [*_LINE_ENDS.finditer(text), None]:
        line = text[position:end.start() if end else len(text)]
        line_number = number
        if end:
            position = end.end()
            number += max(end.group().count("\n"), end.group().count("\r"))
        if line.startswith(("#", ";")):
            continue
        line = line.lstrip(_BLANKS)
        if not line:
            continue
        if line.startswith("["):
            name, closed, behind = line[1:].partition("]")
            if closed and name and "[" not in name and not behind.strip(_BLANKS):
                section = name
            else:
                section = None
                result.ignored.append((line_number, line))
            continue
        key, separator, value = line.partition("=")
        if section is None or not separator or not key:
            result.ignored.append((line_number, line))
            continue
        result.sections.setdefault(section, {})[key] = value
    return result
