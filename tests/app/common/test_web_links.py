"""An address from the evidence is opened only if it is an http or https address."""
from __future__ import annotations

import ast
from pathlib import Path

import pytest
from PySide6.QtCore import QUrl

from app.common import web_links

SRC = Path(__file__).resolve().parents[3] / "src"

WEB_ADDRESSES = [
    "http://example.com",
    "https://example.com/path?q=1#part",
    "HTTPS://EXAMPLE.com/",
    "https://user:secret@example.com:8443/x",
    "http://[::1]/",
    "https://例え.jp/",
    "https://example.com/a b",
]

OTHER_TEXTS = [
    "",
    None,
    42,
    b"https://example.com",
    "example.com",
    "file:///etc/passwd",
    "file://\\\\host\\share\\x.exe",
    "\\\\host\\share\\x.exe",
    "//host/share/x.exe",
    "C:\\Windows\\System32\\calc.exe",
    "search-ms:query=x&crumb=location:\\\\host\\share",
    "ms-msdt:/id PCWDiagnostic",
    "javascript:alert(1)",
    "chrome://settings",
    "about:blank",
    "ftp://example.com/x",
    "mailto:someone@example.com",
    # a web scheme without a host
    "https://",
    "http:/x",
    "http:x",
    "http:\\\\host\\share\\x.exe",
    "https:///etc/passwd",
    # not read as an address by Qt
    " https://example.com",
    "https://example.com\n",
    "https://exa mple.com/",
]


@pytest.fixture
def opened(monkeypatch):
    urls = []

    def open_url(url):
        urls.append(url)
        return True

    monkeypatch.setattr(web_links.QDesktopServices, "openUrl", open_url)
    return urls


@pytest.mark.parametrize("text", WEB_ADDRESSES)
def test_a_web_address_is_opened(opened, text):
    assert web_links.web_url(text) is not None
    assert web_links.open_web_url(text) is True
    assert len(opened) == 1
    assert isinstance(opened[0], QUrl)
    assert opened[0].scheme() in ("http", "https")
    assert opened[0].host()


@pytest.mark.parametrize("text", OTHER_TEXTS, ids=repr)
def test_any_other_text_is_not_opened(opened, text):
    assert web_links.web_url(text) is None
    assert web_links.open_web_url(text) is False
    assert opened == []


def test_what_is_opened_is_the_address_that_was_checked(opened):
    web_links.open_web_url("https://example.com/a b?q=ä")
    assert opened[0].toString(QUrl.FullyEncoded) == "https://example.com/a%20b?q=%C3%A4"


def test_a_start_that_fails_is_reported(monkeypatch):
    monkeypatch.setattr(web_links.QDesktopServices, "openUrl", lambda url: False)
    assert web_links.open_web_url("https://example.com") is False


# -- no call site goes around the check --------------------------------------
#
# A scan of the source code. It catches the forms this code base has used: an
# address handed to QDesktopServices.openUrl, and a label or text browser that
# opens its links by itself. It does not see an address that reaches the
# operating system another way (webbrowser, a started program).

def links_opened_without_the_check(root: Path) -> list[str]:
    found = []
    for path in sorted(root.rglob("*.py")):
        where = path.relative_to(root)
        if where.as_posix() == "app/common/web_links.py":
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        # A file of the case folder: QDesktopServices.openUrl(QUrl.fromLocalFile(...))
        local_file_calls = set()
        for node in ast.walk(tree):
            if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)):
                continue
            if node.func.attr == "openUrl":
                argument = node.args[0] if node.args else None
                if (
                    isinstance(argument, ast.Call)
                    and isinstance(argument.func, ast.Attribute)
                    and argument.func.attr == "fromLocalFile"
                ):
                    local_file_calls.add(id(node.func))
        for node in ast.walk(tree):
            # Every other use of openUrl: a call with another argument, and
            # the function handed on (signal.connect(QDesktopServices.openUrl))
            if isinstance(node, ast.Attribute) and node.attr == "openUrl" and id(node) not in local_file_calls:
                found.append((where.as_posix(), node.lineno, "openUrl"))
            if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)):
                continue
            if node.func.attr == "setOpenExternalLinks":
                argument = node.args[0] if node.args else None
                if not (isinstance(argument, ast.Constant) and argument.value is False):
                    found.append((where.as_posix(), node.lineno, "setOpenExternalLinks"))
    return [f"{where}:{line} {what}" for where, line, what in sorted(found)]


def test_no_source_file_opens_an_address_without_the_check():
    assert links_opened_without_the_check(SRC) == []


def test_the_scan_finds_what_it_looks_for(tmp_path):
    (tmp_path / "old.py").write_text(
        "from PySide6.QtCore import QUrl\n"
        "from PySide6.QtGui import QDesktopServices\n"
        "QDesktopServices.openUrl(QUrl(url))\n"
        "QDesktopServices.openUrl(QUrl.fromLocalFile(path))\n"
        "QDesktopServices.openUrl(target)\n"
        "label.setOpenExternalLinks(True)\n"
        "label.setOpenExternalLinks(False)\n"
        "label.setOpenExternalLinks(flag)\n"
        "label.linkActivated.connect(QDesktopServices.openUrl)\n",
        encoding="utf-8",
    )
    assert links_opened_without_the_check(tmp_path) == [
        "old.py:3 openUrl",
        "old.py:5 openUrl",
        "old.py:6 setOpenExternalLinks",
        "old.py:8 setOpenExternalLinks",
        "old.py:9 openUrl",
    ]
