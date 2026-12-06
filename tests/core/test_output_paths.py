"""Output paths built from names of the evidence or of the network (core.output_paths).

One rule for every place that writes a file whose name comes from outside:

- every part of the path is one usable file name (never ``.`` or ``..``, no
  separator), and a usable name stays as it is;
- the finished path lies below the output folder;
- two sources of one run never get the same file, and no source gets a file
  the application writes itself.

``safe_name`` itself is tested in
``tests/extractors/_shared/test_listed_file_copy.py``.
"""
from __future__ import annotations

import threading
import unicodedata
from pathlib import Path

import pytest

from core.output_paths import (
    OutputNames,
    OutputPathError,
    contained_path,
    name_key,
    safe_name,
    safe_relative_path,
)


def files_below(folder: Path) -> list[str]:
    return sorted(p.relative_to(folder).as_posix() for p in folder.rglob("*") if p.is_file())


class TestSafeRelativePath:
    @pytest.mark.parametrize("path", [
        "Users/alice/Pictures/one.jpg",
        "leveldb/000003.log",
        "Version 12/Blobs/ABC",
        "a.b/c d/e-f_g",
        "one.jpg",
    ])
    def test_usable_path_is_unchanged(self, path):
        assert safe_relative_path(path) == path

    @pytest.mark.parametrize("path, parts", [
        ("/Users/alice/one.jpg", ["Users", "alice", "one.jpg"]),
        ("Users//alice///one.jpg", ["Users", "alice", "one.jpg"]),
        ("Users\\alice\\one.jpg", ["Users", "alice", "one.jpg"]),
        ("Users/alice/", ["Users", "alice"]),
    ])
    def test_separators(self, path, parts):
        assert safe_relative_path(path).split("/") == parts

    @pytest.mark.parametrize("path", [
        "../x",
        "../../../../etc/passwd",
        "a/../../x",
        "a/./b",
        "..\\..\\x",
        "/../x",
        "a/.. /x",
        "a/.../x",
    ])
    def test_no_part_leaves_the_folder(self, path, tmp_path):
        result = safe_relative_path(path)

        parts = result.split("/")
        assert not result.startswith("/")
        assert all(part and set(part) != {"."} for part in parts)
        assert all(part == part.rstrip(". ") for part in parts)
        # The same number of parts: a "dots" part became a name, it was not dropped
        assert (tmp_path / result).resolve().parent != tmp_path.resolve().parent
        assert tmp_path.resolve() in (tmp_path / result).resolve().parents

    def test_dot_parts_of_two_paths_stay_different(self):
        assert safe_relative_path("a/../x") != safe_relative_path("a/./x")
        assert safe_relative_path("a/../x") != safe_relative_path("a/x")

    @pytest.mark.parametrize("path", ["", "/", "//", "\\", "/\\/"])
    def test_empty_path_is_refused(self, path):
        with pytest.raises(OutputPathError):
            safe_relative_path(path)

    def test_every_part_is_cut(self):
        result = safe_relative_path("a" * 300 + "/" + "b" * 300, max_bytes=100)

        assert all(len(part.encode()) <= 100 + len("~12345678") for part in result.split("/"))

    def test_device_name_as_a_folder(self):
        assert safe_relative_path("NUL/con.txt/x").split("/")[0].startswith("_NUL~")
        assert safe_relative_path("NUL/con.txt/x").split("/")[1].startswith("_con.txt~")


class TestContainedPath:
    def test_path_below_the_folder(self, tmp_path):
        assert contained_path(tmp_path, "a/b.txt") == tmp_path / "a" / "b.txt"

    def test_root_is_returned_as_given(self, tmp_path, monkeypatch):
        (tmp_path / "out").mkdir()
        monkeypatch.chdir(tmp_path)

        assert contained_path(Path("out"), "a.txt") == Path("out") / "a.txt"

    @pytest.mark.parametrize("relative", [
        "../x",
        "a/../../x",
        "/etc/passwd",
        ".",
        "",
        "a/..",
    ])
    def test_path_outside_is_refused(self, relative, tmp_path):
        with pytest.raises(OutputPathError):
            contained_path(tmp_path / "out", relative)

    def test_dot_dot_that_stays_inside_is_allowed(self, tmp_path):
        assert contained_path(tmp_path, "a/../b.txt") == tmp_path / "a/../b.txt"

    def test_link_that_leads_out_is_refused(self, tmp_path):
        out = tmp_path / "out"
        out.mkdir()
        (tmp_path / "elsewhere").mkdir()
        try:
            (out / "link").symlink_to(tmp_path / "elsewhere", target_is_directory=True)
        except OSError:
            pytest.skip("no symbolic links here")

        with pytest.raises(OutputPathError):
            contained_path(out, "link/x.txt")

    def test_folder_that_is_a_link_itself(self, tmp_path):
        """The output folder may be reached through a link."""
        (tmp_path / "real").mkdir()
        try:
            (tmp_path / "out").symlink_to(tmp_path / "real", target_is_directory=True)
        except OSError:
            pytest.skip("no symbolic links here")

        assert contained_path(tmp_path / "out", "a.txt") == tmp_path / "out" / "a.txt"

    def test_error_is_a_value_error(self, tmp_path):
        with pytest.raises(ValueError):
            contained_path(tmp_path, "../x")


class TestClaim:
    def test_first_source_gets_the_path(self, tmp_path):
        names = OutputNames(tmp_path)

        assert names.claim("a/b.txt", "source 1") == tmp_path / "a" / "b.txt"

    def test_second_source_is_refused(self, tmp_path):
        names = OutputNames(tmp_path)
        names.claim("a/b.txt", "Users/alice/b.txt")

        with pytest.raises(OutputPathError, match="Users/alice/b.txt"):
            names.claim("a/b.txt", "Users/bob/b.txt")

    @pytest.mark.parametrize("second", ["A/B.TXT", "a/B.txt", "a//b.txt", "a/./b.txt", "a\\b.txt", "x/../a/b.txt"])
    def test_same_file_under_another_spelling_is_refused(self, second, tmp_path):
        names = OutputNames(tmp_path)
        names.claim("a/b.txt")

        with pytest.raises(OutputPathError):
            names.claim(second)

    def test_same_name_in_two_unicode_forms_is_refused(self, tmp_path):
        names = OutputNames(tmp_path)
        names.claim(unicodedata.normalize("NFC", "café.txt"))

        with pytest.raises(OutputPathError):
            names.claim(unicodedata.normalize("NFD", "café.txt"))

    def test_names_that_every_file_system_keeps_apart(self, tmp_path):
        names = OutputNames(tmp_path)
        names.claim("strasse")

        assert names.claim("straße") == tmp_path / "straße"

    @pytest.mark.parametrize("relative", ["../x", "/etc/x", "a/../../x", ".", ""])
    def test_path_outside_is_refused(self, relative, tmp_path):
        with pytest.raises(OutputPathError):
            OutputNames(tmp_path / "out").claim(relative)

    @pytest.mark.parametrize("relative", [
        "manifest.json",
        "MANIFEST.JSON",
        "manifest.part-0001.jsonl",
        "manifest.part-0002.jsonl",
        "thumbnails",
        "thumbnails/a.jpg",
        "Thumbnails/deep/a.jpg",
    ])
    def test_name_of_the_application_is_refused(self, relative, tmp_path):
        names = OutputNames(tmp_path, own_names=["manifest.json", "manifest.part-*.jsonl", "thumbnails"])

        with pytest.raises(OutputPathError, match="used by the application itself"):
            names.claim(relative)

    @pytest.mark.parametrize("relative", ["manifest.json.txt", "a/manifest.json", "thumbnails2", "my_thumbnails/a.jpg"])
    def test_other_names_are_free(self, relative, tmp_path):
        names = OutputNames(tmp_path, own_names=["manifest.json", "manifest.part-*.jsonl", "thumbnails"])

        assert names.claim(relative) == tmp_path / relative

    def test_file_where_a_folder_is(self, tmp_path):
        names = OutputNames(tmp_path)
        names.claim("a/b.txt")

        with pytest.raises(OutputPathError, match="folder"):
            names.claim("a")

    def test_folder_where_a_file_is(self, tmp_path):
        names = OutputNames(tmp_path)
        names.claim("a", "the file")

        with pytest.raises(OutputPathError, match="the file"):
            names.claim("a/b.txt")

    def test_released_name_is_free_again(self, tmp_path):
        names = OutputNames(tmp_path)
        dest_path = names.claim("a/b.txt", "first")

        names.release(dest_path)

        assert names.claim("a/b.txt", "second") == dest_path
        assert names.claim("a2") == tmp_path / "a2"
        assert names.sources() == ["second", ""]

    def test_release_frees_the_folder_only_when_it_is_empty(self, tmp_path):
        names = OutputNames(tmp_path)
        first = names.claim("a/b.txt")
        names.claim("a/c.txt")

        names.release(first)

        with pytest.raises(OutputPathError):
            names.claim("a")

    def test_release_of_an_unknown_path_does_nothing(self, tmp_path):
        names = OutputNames(tmp_path)
        names.claim("a.txt")

        names.release(tmp_path / "other.txt")
        names.release("../outside.txt")

        assert names.sources() == [""]


class TestUnique:
    def test_free_name_is_unchanged(self, tmp_path):
        assert OutputNames(tmp_path).unique("a/b.txt") == tmp_path / "a" / "b.txt"

    def test_taken_name_gets_a_number(self, tmp_path):
        names = OutputNames(tmp_path)

        got = [names.unique("a/b.txt", f"source {n}").relative_to(tmp_path).as_posix() for n in range(4)]

        assert got == ["a/b.txt", "a/b_2.txt", "a/b_3.txt", "a/b_4.txt"]

    @pytest.mark.parametrize("name, second", [
        ("Cookies", "Cookies_2"),
        ("archive.tar.gz", "archive.tar_2.gz"),
        (".hidden", ".hidden_2"),
        ("name.", "name._2"),
        ("Favicons.db-wal", "Favicons.db-wal_2"),
        ("p0_chrome__home_u_.config_google-chrome_Default_Cookies",
         "p0_chrome__home_u_.config_google-chrome_Default_Cookies_2"),
        ("photo.JPEG", "photo_2.JPEG"),
    ])
    def test_where_the_number_goes(self, name, second, tmp_path):
        names = OutputNames(tmp_path)
        names.unique(name)

        assert names.unique(name).name == second

    def test_other_case_gets_a_number(self, tmp_path):
        names = OutputNames(tmp_path)
        names.unique("a/Cookies")

        assert names.unique("A/COOKIES") == tmp_path / "A" / "COOKIES_2"

    def test_numbered_name_that_is_taken_is_skipped(self, tmp_path):
        names = OutputNames(tmp_path)
        names.unique("b_2.txt")
        names.unique("b.txt")

        assert names.unique("b.txt") == tmp_path / "b_3.txt"

    def test_name_of_the_application(self, tmp_path):
        names = OutputNames(tmp_path, own_names=["manifest.json", "manifest.part-*.jsonl", "thumbnails"])

        assert names.unique("manifest.json") == tmp_path / "_manifest.json"
        assert names.unique("manifest.json") == tmp_path / "_manifest_2.json"
        assert names.unique("Manifest.part-0003.jsonl") == tmp_path / "_Manifest.part-0003.jsonl"
        assert names.unique("thumbnails") == tmp_path / "_thumbnails"

    def test_folder_of_the_application(self, tmp_path):
        """Nothing is put below a folder of the application: the folder part is changed."""
        names = OutputNames(tmp_path, own_names=["thumbnails"])

        assert names.unique("thumbnails/a.jpg") == tmp_path / "_thumbnails" / "a.jpg"
        assert names.unique("THUMBNAILS/a.jpg") == tmp_path / "_THUMBNAILS" / "a_2.jpg"
        assert names.unique("thumbnails/b.jpg") == tmp_path / "_thumbnails" / "b.jpg"

    def test_pattern_that_takes_every_changed_name_ends(self, tmp_path):
        names = OutputNames(tmp_path, own_names=["*"])

        with pytest.raises(OutputPathError, match="no free output name"):
            names.unique("a.txt")

    def test_on_disk(self, tmp_path):
        (tmp_path / "a.txt").write_text("of an earlier run")
        (tmp_path / "a_2.txt").write_text("of an earlier run")

        assert OutputNames(tmp_path).unique("a.txt") == tmp_path / "a.txt"
        assert OutputNames(tmp_path).unique("a.txt", on_disk=True) == tmp_path / "a_3.txt"

    def test_link_inside_the_folder_counts_as_its_target(self, tmp_path):
        """A write through the link would land in its target: the target is what is reserved."""
        try:
            (tmp_path / "a.txt").symlink_to(tmp_path / "b.txt")
        except OSError:
            pytest.skip("no symbolic links here")
        names = OutputNames(tmp_path)

        assert names.unique("a.txt") == tmp_path / "b.txt"
        assert names.unique("b.txt") == tmp_path / "b_2.txt"

    @pytest.mark.parametrize("relative", ["../x", "/etc/x", "a/../../x", "."])
    def test_path_outside_is_refused(self, relative, tmp_path):
        with pytest.raises(OutputPathError):
            OutputNames(tmp_path / "out").unique(relative)

    def test_folder_where_a_file_is_is_refused(self, tmp_path):
        names = OutputNames(tmp_path)
        names.unique("a", "the file")

        with pytest.raises(OutputPathError, match="the file"):
            names.unique("a/b.txt")

    def test_file_where_a_folder_is_gets_a_number(self, tmp_path):
        names = OutputNames(tmp_path)
        names.unique("a/b.txt")

        assert names.unique("a") == tmp_path / "a_2"

    def test_returned_paths_are_below_the_folder_as_given(self, tmp_path, monkeypatch):
        (tmp_path / "out").mkdir()
        monkeypatch.chdir(tmp_path)

        dest_path = OutputNames(Path("out")).unique("a/b.txt")

        assert dest_path == Path("out") / "a" / "b.txt"
        assert dest_path.relative_to(Path("out")).as_posix() == "a/b.txt"

    def test_folder_reserved_for_one_source(self, tmp_path):
        """The files of two sources are never mixed in one folder."""
        names = OutputNames(tmp_path, own_names=["manifest.json"])

        first = names.unique_folder("favicons/alice", "partition 1")
        second = names.unique_folder("favicons/alice", "partition 2")

        assert (first, second) == (tmp_path / "favicons" / "alice", tmp_path / "favicons" / "alice_2")
        assert names.unique("favicons/alice/Favicons.db") == first / "Favicons.db"
        assert names.unique("favicons/alice_2/Favicons.db") == second / "Favicons.db"
        # A file never gets the name of a folder, nor a folder the name of a file
        assert names.unique("favicons/alice") == tmp_path / "favicons" / "alice_3"
        assert names.unique_folder("favicons/alice/Favicons.db") == first / "Favicons_2.db"
        assert names.unique_folder("manifest.json") == tmp_path / "_manifest.json"

    def test_folder_that_holds_files_already_is_taken(self, tmp_path):
        names = OutputNames(tmp_path)
        names.unique("a/b.txt")

        assert names.unique_folder("a") == tmp_path / "a_2"

    def test_folder_is_resolved_once(self, tmp_path, monkeypatch):
        """Many files into one folder: the folder is checked once, not for every file."""
        names = OutputNames(tmp_path)
        resolved = []
        real_resolve = Path.resolve
        monkeypatch.setattr(Path, "resolve", lambda self, *a, **k: resolved.append(self) or real_resolve(self, *a, **k))

        for number in range(200):
            names.unique(f"Users/alice/Pictures/{number}.jpg")

        assert len(resolved) <= 3

    def test_link_that_leads_out_is_refused_also_after_the_folder_was_checked(self, tmp_path):
        out = tmp_path / "out"
        (out / "a").mkdir(parents=True)
        (tmp_path / "elsewhere.txt").write_text("outside")
        names = OutputNames(out)
        names.unique("a/first.txt")
        try:
            (out / "a" / "link.txt").symlink_to(tmp_path / "elsewhere.txt")
        except OSError:
            pytest.skip("no symbolic links here")

        with pytest.raises(OutputPathError):
            names.unique("a/link.txt")

    def test_many_sources_with_one_name_do_not_search_from_the_start(self, tmp_path):
        """The cost of n equal names is n steps, not n * n."""
        names = OutputNames(tmp_path)
        steps = []
        real_taken = names._taken
        names._taken = lambda parts: steps.append(1) or real_taken(parts)

        got = [names.unique("a/same.bin") for _ in range(500)]

        assert len(set(got)) == 500
        assert got[-1] == tmp_path / "a" / "same_500.bin"
        assert len(steps) <= 2 * 500

    def test_number_search_after_a_release(self, tmp_path):
        names = OutputNames(tmp_path)
        first = names.unique("a.txt")
        names.unique("a.txt")

        names.release(first)

        assert names.unique("a.txt") == tmp_path / "a.txt"
        assert names.unique("a.txt") == tmp_path / "a_3.txt"

    @pytest.mark.parametrize("first, second", [
        ("manifest.json", "manife\u017ft.json"),
        ("file.txt", "F\u0131LE.TXT"),
        ("kelvin", "\u212aELVIN"),
    ])
    def test_letters_with_the_same_upper_case_letter_are_one_name(self, first, second, tmp_path):
        """A file system that ignores case compares upper-case forms: long s is S, dotless i is I."""
        names = OutputNames(tmp_path, own_names=["manifest.json"])
        got = names.unique(first)

        assert names.unique(second) != got
        assert name_key(first) == name_key(second)
        if first == "manifest.json":
            assert names.is_own(second)

    def test_many_threads_get_different_names(self, tmp_path):
        names = OutputNames(tmp_path)
        got: list[Path] = []
        lock = threading.Lock()

        def worker():
            for _ in range(200):
                dest_path = names.unique("same/name.bin")
                with lock:
                    got.append(dest_path)

        threads = [threading.Thread(target=worker) for _ in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        assert len(got) == 1600
        assert len(set(got)) == 1600


class TestTogether:
    """Naming and reservation as the copy sites use them."""

    def test_crafted_names_stay_below_the_folder_and_apart(self, tmp_path):
        out = tmp_path / "case" / "output"
        out.mkdir(parents=True)
        names = OutputNames(out, own_names=["manifest.json"])
        sources = [
            "leveldb/000003.log",
            "leveldb/../../../../outside.txt",
            "leveldb/..\\..\\outside.txt",
            "/abs/olute.txt",
            "manifest.json",
            "MANIFEST.json",
            "leveldb/000003.LOG",
            "leveldb/000003.log",
            "nul",
            "a" * 400,
        ]

        for number, source in enumerate(sources):
            dest_path = names.unique(safe_relative_path(source), source)
            dest_path.parent.mkdir(parents=True, exist_ok=True)
            assert not dest_path.exists()
            dest_path.write_text(str(number))

        assert len(files_below(out)) == len(sources)
        assert files_below(tmp_path) == [f"case/output/{name}" for name in files_below(out)]
        assert "manifest.json" not in [name.lower() for name in files_below(out)]
        assert (out / "leveldb" / "000003.log").read_text() == "0"

    def test_safe_name_of_one_part(self):
        """A part is one name: what safe_relative_path does for each part."""
        assert safe_relative_path("a:b/c") == f"{safe_name('a:b')}/c"
