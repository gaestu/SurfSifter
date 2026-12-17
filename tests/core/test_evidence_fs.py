from pathlib import Path

import pytest

from core.evidence_fs import MountedFS, find_ewf_segments


def test_mounted_fs_iter_and_open(tmp_path: Path) -> None:
    mount = tmp_path / "mount"
    data_dir = mount / "Users" / "Alice" / "AppData"
    data_dir.mkdir(parents=True)
    file_path = data_dir / "example.txt"
    file_path.write_text("https://example.com", encoding="utf-8")

    fs = MountedFS(mount)
    paths = list(fs.iter_paths("Users/*/AppData/*.txt"))
    assert "Users/Alice/AppData/example.txt" in paths

    with fs.open_for_read("Users/Alice/AppData/example.txt") as handle:
        content = handle.read().decode("utf-8")
        assert content == "https://example.com"

    assert fs.list_users() == ["Alice"]


class TestMountedFSPatternLevels:
    """A pattern with ``/`` is matched level by level, as ``PyEwfTskFS`` does it."""

    FILES = [
        "Data/App/logs/V0100001.log",
        "Data/App/logs/V01old/V0100009.log",
        "Data/App/logs/other.txt",
        "Data/App/Extensions/abc/1.0_0/manifest.json",
        "Data/App/Extensions/abc/1.0_0/node_modules/m/manifest.json",
        "Data/Other/logs/V0100002.log",
        "top.log",
    ]

    @pytest.fixture
    def mount(self, tmp_path: Path) -> Path:
        for rel in self.FILES:
            target = tmp_path / "mount" / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(b"x")
        return tmp_path / "mount"

    @pytest.mark.parametrize("pattern, expected", [
        ("Data/App/logs/V01*.log", ["Data/App/logs/V0100001.log"]),
        ("Data/*/logs/V01*.log", ["Data/App/logs/V0100001.log", "Data/Other/logs/V0100002.log"]),
        ("Data/App/Extensions/*/*/manifest.json", ["Data/App/Extensions/abc/1.0_0/manifest.json"]),
        ("Data/App/logs/*", [
            "Data/App/logs/V0100001.log", "Data/App/logs/V01old", "Data/App/logs/other.txt",
        ]),
        ("Data/App/logs/", ["Data/App/logs"]),
        ("Data/App", ["Data/App"]),
        ("Data/*/nothing", []),
        # The only "/" is the leading one: the root of the evidence, one level
        ("/*.log", ["top.log"]),
        ("//top*", ["top.log"]),
        ("/Data", ["Data"]),
    ])
    def test_a_star_stays_inside_one_folder_name(self, mount: Path, pattern: str, expected) -> None:
        from tests.fixtures.tsk_stand_in import tsk_fs

        assert sorted(MountedFS(mount).iter_paths(pattern)) == expected
        # The same answer as the search of an image
        assert sorted(tsk_fs(mount).iter_paths(pattern)) == expected

    def test_a_pattern_without_a_slash_is_matched_against_the_whole_path(self, mount: Path) -> None:
        found = sorted(MountedFS(mount).iter_paths("*.log"))

        assert found == [
            "Data/App/logs/V0100001.log", "Data/App/logs/V01old/V0100009.log",
            "Data/Other/logs/V0100002.log", "top.log",
        ]

    def test_a_pattern_with_two_stars_is_matched_against_the_whole_path(self, mount: Path) -> None:
        found = sorted(MountedFS(mount).iter_paths("Data/**/manifest.json"))

        assert found == [
            "Data/App/Extensions/abc/1.0_0/manifest.json",
            "Data/App/Extensions/abc/1.0_0/node_modules/m/manifest.json",
        ]


def test_mounted_fs_open_rejects_path_traversal(tmp_path: Path) -> None:
    mount = tmp_path / "mount"
    mount.mkdir()
    outside = tmp_path / "secret.txt"
    outside.write_text("secret", encoding="utf-8")

    fs = MountedFS(mount)
    with pytest.raises(ValueError, match="Path traversal attempt"):
        fs.open_for_read("../secret.txt")


def test_mounted_fs_stat_rejects_path_traversal(tmp_path: Path) -> None:
    mount = tmp_path / "mount"
    mount.mkdir()
    outside = tmp_path / "secret.txt"
    outside.write_text("secret", encoding="utf-8")

    fs = MountedFS(mount)
    with pytest.raises(ValueError, match="Path traversal attempt"):
        fs.stat("../secret.txt")


class TestMountedFSLeadingSlash:
    """A leading slash means the root of the mounted directory, as in PyEwfTskFS (#99).

    File list paths written by fls have this form.
    """

    REL = "Users/alice/AppData/Roaming/Mozilla/Firefox/Profiles/abc.default/cookies.sqlite"

    @pytest.fixture
    def fs(self, tmp_path: Path) -> MountedFS:
        mount = tmp_path / "mount"
        target = mount / self.REL
        target.parent.mkdir(parents=True)
        target.write_bytes(b"cookie-db")
        (tmp_path / "secret.txt").write_text("secret", encoding="utf-8")
        return MountedFS(mount)

    @pytest.mark.parametrize("prefix", ["/", "//"], ids=["slash", "double-slash"])
    def test_read_file(self, fs: MountedFS, prefix: str) -> None:
        assert fs.read_file(prefix + self.REL) == b"cookie-db"
        assert fs.read_file(self.REL) == b"cookie-db"

    def test_open_for_read_and_stream(self, fs: MountedFS) -> None:
        with fs.open_for_read("/" + self.REL) as handle:
            assert handle.read() == b"cookie-db"
        assert b"".join(fs.open_for_stream("/" + self.REL)) == b"cookie-db"

    def test_stat(self, fs: MountedFS) -> None:
        assert fs.stat("/" + self.REL).size_bytes == len(b"cookie-db")
        assert fs.stat("/" + self.REL) == fs.stat(self.REL)

    @pytest.mark.parametrize("pattern", [
        "Users/*/AppData/Roaming/Mozilla/Firefox/Profiles/*/cookies.sqlite",
        "/Users/*/AppData/Roaming/Mozilla/Firefox/Profiles/*/cookies.sqlite",
        "//Users/*/AppData/Roaming/Mozilla/Firefox/Profiles/*/cookies.sqlite",
        REL,
        f"/{REL}",
    ])
    def test_iter_paths(self, fs: MountedFS, pattern: str) -> None:
        # The paths found have no leading slash, whatever the pattern has
        assert list(fs.iter_paths(pattern)) == [self.REL]

    def test_walk_directory(self, fs: MountedFS) -> None:
        assert list(fs.walk_directory("/Users/alice")) == [self.REL]
        assert list(fs.walk_directory("/")) == [self.REL]

    @pytest.mark.parametrize(
        "path",
        ["/../secret.txt", "/Users/../../secret.txt", "../secret.txt"],
    )
    def test_traversal_is_still_rejected(self, fs: MountedFS, path: str) -> None:
        with pytest.raises(ValueError, match="Path traversal attempt"):
            fs.read_file(path)
        with pytest.raises(ValueError, match="Path traversal attempt"):
            fs.stat(path)
        with pytest.raises(ValueError, match="Path traversal attempt"):
            list(fs.open_for_stream(path))

    def test_absolute_host_path_stays_inside_the_mount(self, fs: MountedFS, tmp_path: Path) -> None:
        """An absolute path is looked up below the mount, never on the host."""
        host_file = tmp_path / "secret.txt"
        with pytest.raises(FileNotFoundError):
            fs.read_file(str(host_file))
        with pytest.raises(FileNotFoundError):
            fs.stat(str(host_file))

    def test_symlink_leaving_the_mount_is_rejected(self, fs: MountedFS, tmp_path: Path) -> None:
        link = fs.mount_point / "Users" / "escape"
        try:
            link.symlink_to(tmp_path)
        except (OSError, NotImplementedError):
            pytest.skip("symlinks not supported here")
        for path in ("Users/escape/secret.txt", "/Users/escape/secret.txt"):
            with pytest.raises(ValueError, match="Path traversal attempt"):
                fs.read_file(path)


def test_find_ewf_segments_single(tmp_path: Path) -> None:
    """Test discovery of single-segment E01 file."""
    e01 = tmp_path / "evidence.E01"
    e01.write_text("fake ewf data")

    segments = find_ewf_segments(e01)
    assert len(segments) == 1
    assert segments[0] == e01


def test_find_ewf_segments_multiple_uppercase(tmp_path: Path) -> None:
    """Test discovery of multi-segment E01 files (uppercase)."""
    e01 = tmp_path / "image.E01"
    e02 = tmp_path / "image.E02"
    e03 = tmp_path / "image.E03"

    e01.write_text("segment 1")
    e02.write_text("segment 2")
    e03.write_text("segment 3")

    segments = find_ewf_segments(e01)
    assert len(segments) == 3
    assert segments == [e01, e02, e03]


def test_find_ewf_segments_multiple_lowercase(tmp_path: Path) -> None:
    """Test discovery of multi-segment e01 files (lowercase)."""
    e01 = tmp_path / "case.e01"
    e02 = tmp_path / "case.e02"

    e01.write_text("segment 1")
    e02.write_text("segment 2")

    segments = find_ewf_segments(e01)
    assert len(segments) == 2
    assert segments == [e01, e02]


def test_find_ewf_segments_gaps(tmp_path: Path) -> None:
    """Test that segment discovery stops at first gap."""
    e01 = tmp_path / "data.E01"
    e02 = tmp_path / "data.E02"
    e04 = tmp_path / "data.E04"  # Gap at E03

    e01.write_text("segment 1")
    e02.write_text("segment 2")
    e04.write_text("segment 4")

    segments = find_ewf_segments(e01)
    # Should stop at E03 (missing), not include E04
    assert len(segments) == 2
    assert segments == [e01, e02]


def test_find_ewf_segments_not_found(tmp_path: Path) -> None:
    """Test error when first segment doesn't exist."""
    missing = tmp_path / "missing.E01"

    with pytest.raises(FileNotFoundError, match="E01 segment not found"):
        find_ewf_segments(missing)


def test_find_ewf_segments_unusual_extension(tmp_path: Path) -> None:
    """Test handling of non-standard extensions (fallback to single file)."""
    unusual = tmp_path / "data.raw"
    unusual.write_text("raw disk image")

    # Should return single file (with warning logged)
    segments = find_ewf_segments(unusual)
    assert len(segments) == 1
    assert segments[0] == unusual


# =============================================================================
# The segments of an image: the EWF naming in full (#196)
# =============================================================================


def _segment_set(folder: Path, stem: str, extensions: list) -> list:
    paths = []
    for extension in extensions:
        path = folder / f"{stem}{extension}"
        path.write_bytes(b"")
        paths.append(path)
    return paths


def _upper_extensions(count: int) -> list:
    from core.evidence_fs import ewf_segment_extension

    return [ewf_segment_extension(".E01", number) for number in range(1, count + 1)]


def test_ewf_segment_extension_follows_the_naming_of_libewf() -> None:
    from core.evidence_fs import ewf_segment_extension

    assert [ewf_segment_extension(".E01", n) for n in (1, 2, 9, 10, 99)] == [".E01", ".E02", ".E09", ".E10", ".E99"]
    assert [ewf_segment_extension(".E01", n) for n in (100, 101, 125, 126, 775, 776, 777)] == [
        ".EAA", ".EAB", ".EAZ", ".EBA", ".EZZ", ".FAA", ".FAB",
    ]
    assert [ewf_segment_extension(".e01", n) for n in (99, 100, 776)] == [".e99", ".eaa", ".faa"]
    # The naming ends with .ZZZ
    last = 100 + 22 * 26 * 26 - 1
    assert ewf_segment_extension(".E01", last) == ".ZZZ"
    assert ewf_segment_extension(".E01", last + 1) is None
    assert ewf_segment_extension(".e01", last) == ".zzz"


def test_a_set_that_runs_past_ezz_is_taken_whole(tmp_path: Path) -> None:
    # .E01 to .E99, .EAA to .EZZ, .FAA, .FAB: 777 segments
    expected = _segment_set(tmp_path, "disk", _upper_extensions(777))

    segments = find_ewf_segments(expected[0])

    assert segments == expected
    assert [path.suffix for path in segments[97:101]] == [".E98", ".E99", ".EAA", ".EAB"]
    assert [path.suffix for path in segments[-3:]] == [".EZZ", ".FAA", ".FAB"]


def test_a_lower_case_set_past_e99_keeps_its_case(tmp_path: Path) -> None:
    from core.evidence_fs import ewf_segment_extension

    expected = _segment_set(tmp_path, "case", [ewf_segment_extension(".e01", n) for n in range(1, 103)])

    assert find_ewf_segments(expected[0]) == expected


def test_files_beside_an_image_are_not_segments(tmp_path: Path) -> None:
    expected = _segment_set(tmp_path, "disk", [".E01", ".E02"])
    _segment_set(tmp_path, "disk", [".exe", ".sha256", ".sqlite", ".Env", ".E01.txt", ".S01", ".Ex01"])
    _segment_set(tmp_path, "other", [".E03"])

    assert find_ewf_segments(expected[0]) == expected


def test_the_list_ends_at_the_first_missing_letter_segment(tmp_path: Path) -> None:
    extensions = _upper_extensions(102)  # up to .EAC
    expected = _segment_set(tmp_path, "disk", extensions[:100])  # up to .EAA
    _segment_set(tmp_path, "disk", extensions[101:])  # .EAC, .EAB is missing

    assert find_ewf_segments(expected[0]) == expected


@pytest.mark.parametrize("later", [".E02", ".e05", ".EAA"])
def test_a_later_segment_is_not_the_start_of_a_set(tmp_path: Path, later: str) -> None:
    from core.evidence_fs import is_ewf_first_segment

    segment = _segment_set(tmp_path, "disk", [later])[0]
    _segment_set(tmp_path, "disk", [".E03", ".E06", ".EAB"])

    assert is_ewf_first_segment(segment) is False
    assert find_ewf_segments(segment) == [segment]


@pytest.mark.parametrize(
    "name, first",
    [("disk.E01", True), ("disk.e01", True), ("DISK.e01", True), ("disk.E02", False), ("disk.Ex01", False),
     ("disk.001", False), ("disk.dd", False), ("disk.E01.zip", False), ("disk", False)],
)
def test_is_ewf_first_segment(name: str, first: bool) -> None:
    from core.evidence_fs import is_ewf_first_segment

    assert is_ewf_first_segment(Path(name)) is first


@pytest.mark.pyewf
@pytest.mark.parametrize(
    "extensions",
    [
        pytest.param(".E", id="upper case past EZZ"),
        pytest.param(".e", id="lower case past e99"),
        pytest.param("gap", id="a gap after EAA"),
    ],
)
def test_the_segments_are_those_pyewf_glob_gives(tmp_path: Path, extensions: str) -> None:
    pyewf = pytest.importorskip("pyewf")
    from core.evidence_fs import ewf_segment_extension

    if extensions == ".E":
        names = _upper_extensions(778)
    elif extensions == ".e":
        names = [ewf_segment_extension(".e01", n) for n in range(1, 105)]
    else:
        names = _upper_extensions(100) + _upper_extensions(103)[101:]  # .EAB is missing
    paths = _segment_set(tmp_path, "disk", names)
    _segment_set(tmp_path, "disk", [".exe", ".sha256"])

    assert [str(path) for path in find_ewf_segments(paths[0])] == list(pyewf.glob(str(paths[0])))


# =============================================================================
# Junction Loop Detection Tests (- Sync Data Hang Fix)
# =============================================================================


class TestMountedFSJunctionLoops:
    """Test junction/symlink loop handling in MountedFS.

    Tests verify that the filesystem walking doesn't hang on circular
    directory structures (symlinks pointing to parent directories).
    """

    def test_symlink_loop_detection(self, tmp_path: Path) -> None:
        """Test that symlink loops don't cause infinite iteration.

        Simulates NTFS junction like Application Data -> AppData/Roaming.
        """
        mount = tmp_path / "mount"
        users = mount / "Users" / "Alice" / "AppData" / "Roaming"
        users.mkdir(parents=True)

        # Create a file to find
        target_file = users / "test.txt"
        target_file.write_text("data")

        # Create a symlink loop (Linux equivalent of NTFS junction)
        # Application Data -> AppData/Roaming
        app_data_link = mount / "Users" / "Alice" / "Application Data"
        try:
            app_data_link.symlink_to(users, target_is_directory=True)
        except OSError:
            pytest.skip("Unable to create symlink (may need elevated permissions)")

        fs = MountedFS(mount)

        # Should complete without hanging, finding the file via direct path
        # but not infinitely recursing through symlink
        paths = list(fs.iter_paths("Users/*/AppData/Roaming/*.txt"))
        assert "Users/Alice/AppData/Roaming/test.txt" in paths

    def test_iter_paths_completes_with_loops(self, tmp_path: Path) -> None:
        """Test that iter_paths completes even with circular structures.

        Creates multiple levels of circular symlinks to stress-test.
        """
        mount = tmp_path / "mount"
        data_dir = mount / "data" / "level1" / "level2"
        data_dir.mkdir(parents=True)

        # Create a file
        (data_dir / "file.txt").write_text("content")

        # Create circular symlink: level2/back -> level1
        try:
            (data_dir / "back").symlink_to(mount / "data" / "level1", target_is_directory=True)
        except OSError:
            pytest.skip("Unable to create symlink")

        fs = MountedFS(mount)

        # Collect all paths with a timeout-like limit
        paths = []
        max_paths = 1000  # Safety limit
        for i, path in enumerate(fs.iter_paths("data/**/*.txt")):
            paths.append(path)
            if i > max_paths:
                pytest.fail("iter_paths did not terminate - likely infinite loop")

        # Should find the file once
        assert any("file.txt" in p for p in paths)


class TestMountedFSWalkDirectory:
    """Test walk_directory method on MountedFS.

    walk_directory is an optimized method for walking a known directory
    without pattern matching overhead.
    """

    def test_walk_directory_basic(self, tmp_path: Path) -> None:
        """Test basic walk_directory functionality."""
        mount = tmp_path / "mount"
        subdir = mount / "data" / "storage"
        subdir.mkdir(parents=True)

        # Create some files
        (subdir / "file1.txt").write_text("content1")
        (subdir / "file2.log").write_text("content2")

        fs = MountedFS(mount)

        files = list(fs.walk_directory("data/storage"))
        assert len(files) == 2
        assert any("file1.txt" in f for f in files)
        assert any("file2.log" in f for f in files)

    def test_walk_directory_nested(self, tmp_path: Path) -> None:
        """Test walk_directory with nested subdirectories."""
        mount = tmp_path / "mount"
        nested = mount / "data" / "level1" / "level2"
        nested.mkdir(parents=True)

        (mount / "data" / "root.txt").write_text("root")
        (mount / "data" / "level1" / "mid.txt").write_text("mid")
        (nested / "deep.txt").write_text("deep")

        fs = MountedFS(mount)

        files = list(fs.walk_directory("data"))
        assert len(files) == 3
        assert any("root.txt" in f for f in files)
        assert any("mid.txt" in f for f in files)
        assert any("deep.txt" in f for f in files)

    def test_walk_directory_empty(self, tmp_path: Path) -> None:
        """Test walk_directory on empty directory."""
        mount = tmp_path / "mount"
        empty = mount / "empty"
        empty.mkdir(parents=True)

        fs = MountedFS(mount)

        files = list(fs.walk_directory("empty"))
        assert len(files) == 0

    def test_walk_directory_missing(self, tmp_path: Path) -> None:
        """Test walk_directory on non-existent directory."""
        mount = tmp_path / "mount"
        mount.mkdir(parents=True)

        fs = MountedFS(mount)

        # Should return empty, not raise
        files = list(fs.walk_directory("nonexistent"))
        assert len(files) == 0

    def test_walk_directory_only_returns_files(self, tmp_path: Path) -> None:
        """Test that walk_directory only yields files, not directories."""
        mount = tmp_path / "mount"
        subdir = mount / "data" / "subdir"
        subdir.mkdir(parents=True)

        (mount / "data" / "file.txt").write_text("content")

        fs = MountedFS(mount)

        files = list(fs.walk_directory("data"))
        # Should only have the file, not 'subdir'
        assert len(files) == 1
        assert "file.txt" in files[0]


class TestPyEwfTskFSWalkCycleDetection:
    """Test cycle detection in PyEwfTskFS._walk() method.

    These tests use object.__new__ to instantiate PyEwfTskFS without calling
    __init__, then inject mocked _fs/_pytsk3 attributes. This exercises the
    actual production _walk method rather than a copied implementation.
    """

    def _create_mock_pyewftskfs(self, mock_fs, mock_pytsk3):
        """Create a PyEwfTskFS instance with injected mocks, bypassing __init__."""
        from core.evidence_fs import PyEwfTskFS

        # Create instance without calling __init__
        instance = object.__new__(PyEwfTskFS)

        # Inject the mocked dependencies that _walk needs
        instance._fs = mock_fs
        instance._pytsk3 = mock_pytsk3

        return instance

    def test_walk_detects_inode_cycle(self) -> None:
        """Test that _walk skips directories with already-visited inodes.

        Simulates NTFS junction where 'Application Data' points to same
        inode as 'AppData/Roaming', which would cause infinite recursion.
        """
        from unittest.mock import MagicMock

        # Mock pytsk3 module
        mock_pytsk3 = MagicMock()
        mock_pytsk3.TSK_FS_META_TYPE_DIR = 4  # Directory type constant
        mock_pytsk3.TSK_FS_META_TYPE_REG = 1  # Regular file type

        # Create mock directory entries
        def make_entry(name: str, is_dir: bool, inode: int):
            entry = MagicMock()
            entry.info.name.name = name.encode()
            entry.info.meta.type = mock_pytsk3.TSK_FS_META_TYPE_DIR if is_dir else mock_pytsk3.TSK_FS_META_TYPE_REG
            entry.info.meta.addr = inode
            return entry

        # Root directory has: Users (dir, inode 100)
        root_entries = [
            make_entry(".", True, 1),
            make_entry("..", True, 1),
            make_entry("Users", True, 100),
        ]

        # Users has: Alice (dir, inode 200)
        users_entries = [
            make_entry(".", True, 100),
            make_entry("..", True, 1),
            make_entry("Alice", True, 200),
        ]

        # Alice has: AppData (inode 300), Application Data (inode 300 - SAME! junction)
        alice_entries = [
            make_entry(".", True, 200),
            make_entry("..", True, 100),
            make_entry("AppData", True, 300),
            make_entry("Application Data", True, 300),  # Junction - same inode!
        ]

        # AppData has: file.txt (inode 400)
        appdata_entries = [
            make_entry(".", True, 300),
            make_entry("..", True, 200),
            make_entry("file.txt", False, 400),
        ]

        # Mock filesystem open_dir to return appropriate entries
        mock_fs = MagicMock()
        def mock_open_dir(path):
            dir_mock = MagicMock()
            if path == "/":
                dir_mock.__iter__ = lambda self: iter(root_entries)
            elif path == "/Users":
                dir_mock.__iter__ = lambda self: iter(users_entries)
            elif path == "/Users/Alice":
                dir_mock.__iter__ = lambda self: iter(alice_entries)
            elif path in ("/Users/Alice/AppData", "/Users/Alice/Application Data"):
                dir_mock.__iter__ = lambda self: iter(appdata_entries)
            else:
                raise IOError(f"No such directory: {path}")
            return dir_mock

        mock_fs.open_dir = mock_open_dir

        # Create PyEwfTskFS instance with injected mocks (bypassing __init__)
        walker = self._create_mock_pyewftskfs(mock_fs, mock_pytsk3)

        # Call the ACTUAL _walk method from production code
        paths = list(walker._walk("/"))

        # Should have walked these paths (order may vary due to BFS)
        assert "/Users" in paths
        assert "/Users/Alice" in paths
        assert "/Users/Alice/AppData" in paths
        assert "/Users/Alice/AppData/file.txt" in paths

        # The key test: Application Data should appear in output (it's yielded)
        # but its contents should NOT be walked again (cycle detected)
        assert "/Users/Alice/Application Data" in paths

        # Verify we didn't walk into Application Data (would have duplicate file.txt paths)
        file_txt_count = sum(1 for p in paths if p.endswith("/file.txt"))
        assert file_txt_count == 1, f"Expected 1 file.txt, got {file_txt_count}. Cycle detection failed!"

    def test_walk_handles_none_inode(self) -> None:
        """Test that _walk handles entries without inode gracefully.

        Some filesystem entries may not have valid inode numbers.
        """
        from unittest.mock import MagicMock

        mock_pytsk3 = MagicMock()
        mock_pytsk3.TSK_FS_META_TYPE_DIR = 4
        mock_pytsk3.TSK_FS_META_TYPE_REG = 1

        def make_entry(name: str, is_dir: bool, inode):
            entry = MagicMock()
            entry.info.name.name = name.encode()
            entry.info.meta.type = mock_pytsk3.TSK_FS_META_TYPE_DIR if is_dir else mock_pytsk3.TSK_FS_META_TYPE_REG
            entry.info.meta.addr = inode  # Can be None
            return entry

        root_entries = [
            make_entry(".", True, 1),
            make_entry("..", True, 1),
            make_entry("dir_with_inode", True, 100),
            make_entry("dir_no_inode", True, None),  # No inode - edge case
        ]

        dir_with_inode_entries = [
            make_entry(".", True, 100),
            make_entry("..", True, 1),
            make_entry("file1.txt", False, 200),
        ]

        dir_no_inode_entries = [
            make_entry(".", True, None),
            make_entry("..", True, 1),
            make_entry("file2.txt", False, 201),
        ]

        mock_fs = MagicMock()
        def mock_open_dir(path):
            dir_mock = MagicMock()
            if path == "/":
                dir_mock.__iter__ = lambda self: iter(root_entries)
            elif path == "/dir_with_inode":
                dir_mock.__iter__ = lambda self: iter(dir_with_inode_entries)
            elif path == "/dir_no_inode":
                dir_mock.__iter__ = lambda self: iter(dir_no_inode_entries)
            else:
                raise IOError(f"No such directory: {path}")
            return dir_mock

        mock_fs.open_dir = mock_open_dir

        # Create PyEwfTskFS instance with injected mocks (bypassing __init__)
        walker = self._create_mock_pyewftskfs(mock_fs, mock_pytsk3)

        # Call the ACTUAL _walk method from production code
        paths = list(walker._walk("/"))

        # Should walk both directories even if one has no inode
        assert "/dir_with_inode" in paths
        assert "/dir_no_inode" in paths
        assert "/dir_with_inode/file1.txt" in paths
        assert "/dir_no_inode/file2.txt" in paths
