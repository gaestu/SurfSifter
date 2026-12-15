"""A link of the application into its own repository names a file that is there (#230).

The links are read from the source code. The branch must be ``main``, and the
path after ``/blob/<branch>/`` (or ``/tree/`` or ``/raw/``) is looked up in
the working tree. Nothing is fetched.
"""
from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
SRC = ROOT / "src"

# The branch of the releases, which a user of a release is sent to
BRANCH = "main"

# A link into github.com/gaestu/SurfSifter (branch, path); GitHub does not
# care about the case of the repository name
OWN_LINK = re.compile(
    r"https://github\.com/gaestu/surfsifter/(?:blob|tree|raw)/([^/\s\"']+)/([^\s\"'#?)]+)",
    re.IGNORECASE,
)


def links_into_the_repository(root: Path) -> list[tuple[str, str, str, str]]:
    """(file, link, branch, path in the repository) of every link in the source files below ``root``."""
    found = []
    for path in sorted(root.rglob("*.py")):
        for match in OWN_LINK.finditer(path.read_text(encoding="utf-8")):
            found.append((path.relative_to(root).as_posix(), match.group(0), match.group(1), match.group(2)))
    return found


def wrong_links(links: list[tuple[str, str, str, str]]) -> list[str]:
    """The links whose branch is not ``BRANCH`` or whose path is not in the repository."""
    return [
        f"{where}: {link}"
        for where, link, branch, path in links
        if branch != BRANCH or not (ROOT / path).exists()
    ]


def test_the_tools_guide_link_names_a_file_of_the_repository():
    from app.common.widgets.tools_tab import TOOLS_GUIDE_URL

    match = OWN_LINK.fullmatch(TOOLS_GUIDE_URL)
    assert match is not None, TOOLS_GUIDE_URL
    assert match.group(1) == BRANCH, TOOLS_GUIDE_URL
    assert (ROOT / match.group(2)).is_file(), TOOLS_GUIDE_URL


def test_every_link_into_the_repository_names_a_path_of_it_on_the_main_branch():
    from app.common.widgets.tools_tab import TOOLS_GUIDE_URL

    links = links_into_the_repository(SRC)
    # The scan sees the link of the button
    assert TOOLS_GUIDE_URL in [link for _, link, _, _ in links]
    assert wrong_links(links) == []


def test_the_scan_finds_a_link_to_a_path_that_is_not_there(tmp_path):
    (tmp_path / "old.py").write_text(
        'GUIDE = "https://github.com/gaestu/surfsifter/blob/main/docs/LICENSES.md"\n',
        encoding="utf-8",
    )
    links = links_into_the_repository(tmp_path)
    assert links == [
        ("old.py", "https://github.com/gaestu/surfsifter/blob/main/docs/LICENSES.md", "main", "docs/LICENSES.md")
    ]
    assert wrong_links(links) == ["old.py: https://github.com/gaestu/surfsifter/blob/main/docs/LICENSES.md"]


def test_the_scan_finds_a_link_to_another_branch(tmp_path):
    (tmp_path / "branch.py").write_text(
        'GUIDE = "https://github.com/gaestu/SurfSifter/blob/mian/docs/compliance/LICENSES.md"\n',
        encoding="utf-8",
    )
    links = links_into_the_repository(tmp_path)
    assert [(branch, path) for _, _, branch, path in links] == [("mian", "docs/compliance/LICENSES.md")]
    # The path is there; the branch is not the one of the releases
    assert (ROOT / links[0][3]).is_file()
    assert wrong_links(links) == [
        "branch.py: https://github.com/gaestu/SurfSifter/blob/mian/docs/compliance/LICENSES.md"
    ]


def test_the_button_opens_the_guide_through_web_links(monkeypatch):
    from app.common.widgets import tools_tab

    opened = []
    monkeypatch.setattr(tools_tab, "open_web_url", lambda url: opened.append(url) or True)
    tools_tab.ToolsTab._open_tools_guide(None)
    assert opened == [tools_tab.TOOLS_GUIDE_URL]
