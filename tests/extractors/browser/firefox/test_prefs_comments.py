"""Firefox Browser Config: comments and strings of prefs.js and user.js (#258).

The grammar is that of modules/libpref/parser/src/lib.rs: strings in double or
single quotes, comments ``# ...``, ``// ...`` and ``/* ... */``. Firefox reads
nothing after a comment or a string that never ends; the extractor reads on,
because the lines behind it are evidence too.
"""
from __future__ import annotations

import time

import pytest

from extractors._shared.extraction_warnings import ExtractionWarningCollector
from extractors._shared.unread_parts import UnreadParts
from extractors.browser.firefox.config._parser import _split_statements, parse_firefox_pref_file

HOMEPAGE = 'user_pref("browser.startup.homepage", "https://home.example/");'
PROXY = 'user_pref("network.proxy.type", 1);'
BOTH = {"startup_homepage": "https://home.example/", "proxy_type": "1"}


def unread_parts() -> UnreadParts:
    return UnreadParts("Firefox Browser Config", "prefs.js", "copy")


def parse(raw: str, collector=None, unread=None) -> list:
    return parse_firefox_pref_file(
        raw, browser="firefox", profile="p", source_path="prefs.js", run_id="r", config_type="prefs_js",
        warning_collector=collector, unread=unread_parts() if unread is None else unread,
    )


def values(raw: str) -> dict:
    return {record["config_key"]: record["config_value"] for record in parse(raw)}


def warnings(raw: str) -> list:
    """The statements that could not be read; the note of the file counts them (#233)."""
    collector = ExtractionWarningCollector(extractor_name="firefox_config", run_id="r", evidence_id=1)
    unread = unread_parts()
    parse(raw, collector, unread)
    statements = [warning.context_json["statement"] for warning in collector._warnings]
    if statements:
        assert unread.note.startswith(f"preferences: {len(statements)} statement(s) not read, the first: ")
    else:
        assert unread.note is None
    return statements


def test_the_preferences_between_comment_marks_in_values_are_kept() -> None:
    """The three lines of the issue."""
    raw = "\n".join([
        'user_pref("browser.helperApps.neverAsk.saveToDisk", "text/*");',
        HOMEPAGE,
        'user_pref("browser.helperApps.neverAsk.openFile", "*/y");',
    ])
    assert values(raw) == {
        "helper_apps_never_ask_save_to_disk": "text/*",
        "startup_homepage": "https://home.example/",
        "helper_apps_never_ask_open_file": "*/y",
    }
    assert warnings(raw) == []


@pytest.mark.parametrize("value", ["a /* b */ c", "// c", "# c", "it's", "a;b", "http://a.example/*.js"])
def test_a_mark_inside_a_value_belongs_to_the_value(value: str) -> None:
    raw = f'user_pref("browser.download.dir", "{value}");\n{HOMEPAGE}\n{PROXY}'
    assert values(raw) == {"download_directory": value, **BOTH}


@pytest.mark.parametrize("comment", [
    f"/* {PROXY} */", f"/*\n{PROXY}\n*/", f"// {PROXY}", f"# {PROXY}", "// see /* and */", "// don't", '# a " b',
    "/* a ' b \" c */", "/**/", "/* // */", "/* a * / ; */",
])
def test_a_real_comment_is_left_out(comment: str) -> None:
    raw = f"{comment}\n{HOMEPAGE}\n{comment}\n"
    assert values(raw) == {"startup_homepage": "https://home.example/"}
    assert warnings(raw) == []


def test_a_comment_inside_a_statement() -> None:
    raw = 'user_pref(/* key */ "network.proxy.type" /* */, // kind\n 1 # one\n ) /* end */ ;\n' + HOMEPAGE
    assert values(raw) == BOTH


def test_the_line_of_a_preference_counts_the_lines_of_a_comment() -> None:
    raw = f"/* one\ntwo\nthree */\n\n{HOMEPAGE}\n// five\n{PROXY}\n"
    assert [record["notes"].rsplit("line=")[1] for record in parse(raw)] == ["5", "7"]


@pytest.mark.parametrize("raw, unread", [
    (f"/* never ends\n{HOMEPAGE}\n{PROXY}\n", "/* never ends"),
    (f"{HOMEPAGE}\n/*/ never ends\n{PROXY}\n", "/*/ never ends"),
    (f"{HOMEPAGE}\n{PROXY} /* never ends", "/* never ends"),
])
def test_a_comment_that_never_ends_costs_its_line(raw: str, unread: str) -> None:
    assert values(raw) == BOTH
    assert warnings(raw) == [unread]


@pytest.mark.parametrize("broken", [
    'user_pref("browser.download.dir", "/home/a);',
    'user_pref("browser.download.dir, "/home/a");',
    'user_pref("browser.download.dir", "C:\\dir\\");',
    "user_pref('browser.download.dir', '/home/a);",
    'user_pref("browser.download.dir", "/home/a\n// a line\n',
    "don't",
])
def test_a_string_that_never_ends_costs_its_statement(broken: str) -> None:
    """Before and behind it, once and twice."""
    for raw in (f"{HOMEPAGE}\n{broken}\n{PROXY}", f"{broken}\n{HOMEPAGE}\n{broken}\n{PROXY}\n{broken}"):
        assert values(raw) == BOTH, raw
        assert len(warnings(raw)) == raw.count(broken)


def test_a_line_break_in_a_string_is_part_of_it() -> None:
    """Firefox takes it, also before a text that looks like a preference."""
    text = 'a\n  user_pref(1, 2);\nb'
    assert values(f'user_pref("browser.download.dir", "{text}");\n{PROXY}') == {
        "download_directory": text, "proxy_type": "1",
    }


@pytest.mark.parametrize("comment", ["// c\n", "# c\n", "/* c */"])
@pytest.mark.parametrize("quote", ["\"", "'"])
def test_a_string_before_a_comment_did_end(quote: str, comment: str) -> None:
    """What looks like a preference in it is only text."""
    raw = f"user_pref({quote}a{quote}, {quote}x\nuser_pref(network.proxy.type, 1);\n{quote} {comment});\n{HOMEPAGE}"
    assert values(raw) == {"startup_homepage": "https://home.example/"}
    raw = f"user_pref('a', 'x\n{PROXY}\n' {comment});\n{HOMEPAGE}"
    assert values(raw) == {"startup_homepage": "https://home.example/"}


def test_an_apostrophe_in_a_later_value_is_not_the_missing_quote() -> None:
    name = 'user_pref("browser.download.dir", "/home/x/Bob\', Ann");'
    raw = f"user_pref('a', '/home/a);\n{HOMEPAGE}\n{PROXY}\n{name}"
    assert values(raw) == {**BOTH, "download_directory": "/home/x/Bob', Ann"}
    assert len(warnings(raw)) == 1


def test_a_statement_without_its_end_does_not_hide_the_next_one() -> None:
    """The next preference is lost with it, but not without a word."""
    raw = f'user_pref("browser.download.dir", "b"\n{HOMEPAGE}\n{PROXY}'
    assert values(raw) == {"proxy_type": "1"}
    [statement] = warnings(raw)
    assert HOMEPAGE in statement


def test_a_value_with_a_broken_escape_costs_only_itself() -> None:
    raw = f'user_pref("browser.download.dir", "\\u12");\n{PROXY}'
    assert values(raw) == {"proxy_type": "1"}
    assert len(warnings(raw)) == 1


# Made so that a splitter that reads on from every start would need the square
# of their size
SLOW = {
    "comments without an end": "/*\n" * 400_000,
    "strings without an end": 'user_pref("\n' * 100_001,
    "strings in both quotes": "user_pref(\"\nuser_pref('\n" * 50_001,
    "escaped quotes": 'user_pref("' + '\nuser_pref(\\"' * 100_000,
    "spaces in a value": 'user_pref("a", 1' + " " * 1_000_000 + "2);",
    "brackets and semicolons": 'user_pref("a", ' + '") ;  ' * 200_000,
    "empty lines": 'user_pref("' + "\n" * 1_000_000,
    "strings with one end before many spaces": (
        'user_pref("' + '\nuser_pref(\\"' * 50_000 + '"' + " " * 600_000 + "x"
    ),
    "a long string": 'user_pref("browser.download.dir", "' + "x\\\\" * 500_000 + '");',
}


@pytest.mark.parametrize("name", SLOW)
def test_the_time_grows_with_the_size_only(name: str) -> None:
    started = time.perf_counter()
    parse(SLOW[name] + "\n" + PROXY)
    # Under a second each on a current machine; the square would be hours
    assert time.perf_counter() - started < 20


def test_statements_and_their_lines() -> None:
    assert list(_split_statements('a;\n\n b "x;y" /* ; */ c;d')) == [(1, "a;"), (3, 'b "x;y"   c;'), (3, "d")]
