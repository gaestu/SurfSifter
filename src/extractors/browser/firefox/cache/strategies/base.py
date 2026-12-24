"""
Firefox Cache Extraction Strategies - Base Module

Defines the protocol/interface for extraction strategies and shared utilities.
"""

from __future__ import annotations

import fnmatch
import hashlib
import re
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, Iterator, List, Optional, Protocol, Tuple, Union, TYPE_CHECKING

if TYPE_CHECKING:
    from core.database import Database
    from extractors.filesystem_images.evidence_fs import EvidenceFS
    from extractors.browser.firefox.cache.manifest import ManifestWriter

from core.logging import get_logger
from core.output_paths import name_key, safe_name

from ..._patterns import browser_profile_from_path

LOGGER = get_logger("extractors.cache_firefox.strategies")

# Extraction constants
CHUNK_SIZE = 65536  # 64 KB read chunks
WORK_QUEUE_SIZE = 200  # Max items in work queue


@dataclass
class ExtractionResult:
    """Result from extracting a single cache file."""
    success: bool
    source_path: str
    extracted_path: Optional[str] = None  # Relative path from output_dir
    size_bytes: int = 0
    md5: Optional[str] = None
    sha256: Optional[str] = None
    detected_type: Optional[str] = None
    signature_valid: Optional[bool] = None
    error: Optional[str] = None
    partition_index: Optional[int] = None
    inode: Optional[int] = None
    profile: Optional[str] = None
    # Only for a profile that a profiles.ini places outside the default
    # folders (#6); otherwise the ingestion takes the browser from the path
    browser: Optional[str] = None
    logical_path: Optional[str] = None  # Original path in evidence
    artifact_type: str = "cache_firefox"  # Artifact type for manifest
    # The icat call that read the file: command, offset, exit code, stderr
    # of a failed call (#120). None when icat was not run for the file.
    icat: Optional[Dict[str, Any]] = None
    # A file recovered from a deleted file list row, whether fls marked its
    # record as allocated again, the check of the copy against its name
    # (deleted_files.check_content), and body_verified False for a recovered
    # copy: the check covers the key only (#121)
    deleted: bool = False
    realloc: bool = False
    content_check: Optional[str] = None
    body_verified: Optional[bool] = None
    # Windows stored the deleted file compressed: the copy is not its
    # readable content (compressed_files, #254)
    stored_compressed: bool = False
    # How the sequential and concurrent strategies read the file
    # (``listed_file_read``, #227): ``read_by``, and ``stored_as`` for a file
    # that was stored compressed. None when the file was not read that way.
    read_record: Optional[Dict[str, str]] = None

    def to_dict(self) -> Dict[str, Any]:
        """Convert to manifest entry dict (matches original extractor format)."""
        result = {
            "source_path": self.source_path,
            "success": self.success,
            # Read by record_browser_files: a failed copy is stored in
            # extracted_files with status "error", not "ok" (#120)
            "copy_status": "ok" if self.success else "error",
        }
        if self.extracted_path:
            result["extracted_path"] = self.extracted_path
        if self.size_bytes:
            result["size_bytes"] = self.size_bytes
        if self.md5:
            result["md5"] = self.md5
        if self.sha256:
            result["sha256"] = self.sha256
        if self.detected_type:
            result["detected_type"] = self.detected_type
        if self.signature_valid is not None:
            result["signature_valid"] = self.signature_valid
        if self.error:
            result["error"] = self.error
        if self.partition_index is not None:
            result["partition_index"] = self.partition_index
        if self.inode is not None:
            result["inode"] = self.inode
        if self.profile:
            result["profile"] = self.profile
        if self.browser:
            result["browser"] = self.browser
        if self.logical_path:
            result["logical_path"] = self.logical_path
        # Artifact type (cache_firefox, cache_index, cache_journal, cache_doomed, cache_trash)
        result["artifact_type"] = self.artifact_type
        if self.icat is not None:
            result["icat"] = dict(self.icat)
        if self.deleted:
            result["deleted"] = True
        if self.realloc:
            result["realloc"] = True
        if self.content_check is not None:
            result["content_check"] = self.content_check
        if self.body_verified is not None:
            result["body_verified"] = self.body_verified
        if self.stored_compressed:
            result["stored_compressed"] = True
        if self.read_record is not None:
            result.update(self.read_record)
        return result


@dataclass
class IcatResult:
    """Result from icat command execution."""
    success: bool
    output_path: Optional[Path] = None
    file_size: int = 0
    error: Optional[str] = None
    # What was run and how it ended (#120). ``command`` is the argument list
    # (None if it was never built); ``exit_code`` is None when icat did not
    # exit by itself (timeout) or could not be started.
    command: Optional[List[str]] = None
    exit_code: Optional[int] = None
    stderr: Optional[str] = None
    stderr_truncated: bool = False
    timed_out: bool = False


# The inode column of a file list row on NTFS, as fls writes it:
# <MFT entry>-<attribute type>-<attribute id>
_ATTRIBUTE_ADDRESS = re.compile(r"[0-9]+-[0-9]+-[0-9]+")


@dataclass
class DiscoveredFile:
    """A discovered cache file to be extracted."""
    path: str
    partition_index: Optional[int] = None
    inode: Optional[int] = None
    file_id: Optional[int] = None  # ID in file_list table
    artifact_type: str = "cache_firefox"  # cache_firefox, cache_index, cache_journal, cache_doomed, cache_trash
    # The file list row is deleted; realloc: fls marked its record as
    # allocated again; size_bytes: the size the file list gives (#121)
    deleted: bool = False
    realloc: bool = False
    size_bytes: Optional[int] = None
    # FileListMatch.listed_address of the row: with size_bytes, the row for
    # the read of the sequential and concurrent strategies
    # (``listed_file_read.open_listed_file`` takes the DiscoveredFile, #227)
    listed_address: Optional[int] = None
    # FileListMatch.listed_inode of the row: the inode column as stored,
    # on NTFS "<MFT entry>-<attribute type>-<attribute id>" (see icat_address)
    listed_inode: Optional[str] = None
    # Browser and profile of a file in a profile that a profiles.ini places
    # outside the default folders (#6): the path does not tell them
    browser: Optional[str] = None
    profile: Optional[str] = None
    # Set by compressed_files.mark_compressed (#254). The row of the
    # WofCompressedData stream of a file that is not deleted: icat gives
    # zeros for the file if Windows stores it compressed
    stream_row: Optional["DiscoveredFile"] = None
    # A deleted file that has such a stream, and the row of that stream
    stored_compressed: bool = False

    def __post_init__(self):
        # An inode below 1 is no inode: TSK gives 0 when an entry has no
        # metadata address, and on NTFS inode 0 is $MFT, never a cache file.
        # icat would copy that file under the cache file's path (#119).
        if self.inode is not None and self.inode < 1:
            self.inode = None

    @property
    def icat_address(self) -> Optional[Union[int, str]]:
        """
        What icat is given to read the file: its inode, or None without one.

        For a row of an alternate data stream of an NTFS file
        (``name:stream``) it is the address with the attribute, as the file
        list has it (``<MFT entry>-<attribute type>-<attribute id>``): icat
        then reads that stream. With the number of the entry alone, icat
        reads the default data, the content of the file itself, which would
        be stored under the path of the stream (#227). A row is taken as one
        of a stream by the colon in its name; for a file whose own name has
        a colon, the address names its default data, so the content is the
        same as with the inode.
        """
        if self.inode is None:
            return None
        text = self.listed_inode
        if (
            ":" in self.path.rsplit("/", 1)[-1]
            and isinstance(text, str)
            and _ATTRIBUTE_ADDRESS.fullmatch(text)
            and int(text.split("-", 1)[0]) == self.inode
        ):
            return text
        return self.inode

    def __hash__(self):
        return hash((self.path, self.partition_index, self.inode))

    def __eq__(self, other):
        if not isinstance(other, DiscoveredFile):
            return False
        return (self.path == other.path and
                self.partition_index == other.partition_index and
                self.inode == other.inode)


class UsedNames:
    """The names given to the copies of one run, and the counter each name has reached."""

    def __init__(self) -> None:
        self.names: set = set()
        self.next_counter: Dict[str, int] = {}


@dataclass
class ExtractionContext:
    """Context for extraction operations."""
    evidence_fs: Any  # EvidenceFS
    output_dir: Path
    run_id: str
    manifest_writer: Any  # ManifestWriter
    cancel_event: Optional[Any] = None  # threading.Event
    progress_callback: Optional[Callable[[int, int, str], None]] = None
    log_callback: Optional[Callable[[str], None]] = None
    is_cancelled_callback: Optional[Callable[[], bool]] = None  # Link to callbacks.is_cancelled()
    compute_hash: bool = True  # Whether to compute MD5/SHA256 during extraction
    extractor_version: str = "1.12.0"  # For manifest metadata
    # Names given to the copies in the run folder (shared by the strategies)
    used_names: UsedNames = field(default_factory=UsedNames)
    # The stream rows of files that were copied without being decompressed
    # (compressed_files, #254); the extractor copies them after the files
    streams_to_copy: List[DiscoveredFile] = field(default_factory=list)

    # Statistics
    extracted_count: int = 0
    error_count: int = 0
    skipped_count: int = 0

    def is_cancelled(self) -> bool:
        """Check if extraction should be cancelled."""
        if self.cancel_event and self.cancel_event.is_set():
            return True
        if self.is_cancelled_callback and self.is_cancelled_callback():
            return True
        return False


def note_not_decompressed(file: DiscoveredFile, stored_as: Optional[str], context: ExtractionContext) -> None:
    """Have the stream row of a copied file copied too when the read did not
    decompress the file (#254)."""
    if file.stream_row is not None and not stored_as:
        context.streams_to_copy.append(file.stream_row)


class ExtractionStrategy(ABC):
    """
    Abstract base class for extraction strategies.

    Strategies handle the actual file extraction from evidence.
    Each strategy optimizes for different scenarios:
    - IcatStrategy: Uses SleuthKit icat for E01 images (fastest, inode-based)
    - ConcurrentStrategy: ThreadPool with per-worker E01 handles
    - SequentialStrategy: Simple sequential extraction (MountedFS fallback)
    """

    @property
    @abstractmethod
    def name(self) -> str:
        """Strategy name for logging/manifest."""
        ...

    @abstractmethod
    def can_run(self, context: ExtractionContext) -> bool:
        """
        Check if this strategy can run with current context.

        Args:
            context: Extraction context

        Returns:
            True if strategy is usable
        """
        ...

    @abstractmethod
    def run(
        self,
        files: List[DiscoveredFile],
        context: ExtractionContext,
    ) -> Tuple[int, int]:
        """
        Extract files using this strategy.

        Args:
            files: List of files to extract
            context: Extraction context with output dir, callbacks, etc.

        Returns:
            Tuple of (extracted_count, error_count)
        """
        ...


# Utility functions shared by strategies

def stream_copy_with_hash(
    source,
    dest_path: Path,
    chunk_size: int = CHUNK_SIZE,
    compute_hash: bool = True,
) -> Tuple[int, Optional[str], Optional[str]]:
    """
    Stream copy from file-like source to destination with optional hashing.

    Args:
        source: File-like object to read from
        dest_path: Destination path to write to
        chunk_size: Read chunk size
        compute_hash: Whether to compute MD5/SHA256 (default True)

    Returns:
        Tuple of (file_size, md5_hex or None, sha256_hex or None)
    """
    if compute_hash:
        md5 = hashlib.md5()
        sha256 = hashlib.sha256()
    file_size = 0

    with open(dest_path, 'wb') as f:
        while True:
            chunk = source.read(chunk_size)
            if not chunk:
                break
            f.write(chunk)
            if compute_hash:
                md5.update(chunk)
                sha256.update(chunk)
            file_size += len(chunk)

    if compute_hash:
        return file_size, md5.hexdigest(), sha256.hexdigest()
    return file_size, None, None


def stream_copy_with_hash_from_iterator(
    chunks: Iterator[bytes],
    dest_path: Path,
    compute_hash: bool = True,
) -> Tuple[int, Optional[str], Optional[str]]:
    """
    Stream copy from chunk iterator to destination with optional hashing.

    Args:
        chunks: Iterator yielding byte chunks
        dest_path: Destination path
        compute_hash: Whether to compute MD5/SHA256 (default True)

    Returns:
        Tuple of (file_size, md5_hex or None, sha256_hex or None)
    """
    if compute_hash:
        md5 = hashlib.md5()
        sha256 = hashlib.sha256()
    file_size = 0

    with open(dest_path, 'wb') as f:
        for chunk in chunks:
            f.write(chunk)
            if compute_hash:
                md5.update(chunk)
                sha256.update(chunk)
            file_size += len(chunk)

    if compute_hash:
        return file_size, md5.hexdigest(), sha256.hexdigest()
    return file_size, None, None


def compute_file_hashes(file_path: Path) -> Tuple[str, str]:
    """
    Compute MD5 and SHA256 hashes of a file.

    Args:
        file_path: Path to file

    Returns:
        Tuple of (md5_hex, sha256_hex)
    """
    md5 = hashlib.md5()
    sha256 = hashlib.sha256()

    with open(file_path, 'rb') as f:
        while True:
            chunk = f.read(CHUNK_SIZE)
            if not chunk:
                break
            md5.update(chunk)
            sha256.update(chunk)

    return md5.hexdigest(), sha256.hexdigest()


# The folder of a cache: everything up to the last "cache2" folder
_CACHE_FOLDER = re.compile(r"(.*/)cache2/", re.IGNORECASE | re.DOTALL)
# A profile directly above "cache2" in a folder of no known browser:
# Thunderbird/Profiles/<profile>, a copied mozilla/firefox/<profile>, and
# profile.default of a Tor Browser bundle with an older layout
_OTHER_PROFILE = re.compile(
    r"(?:Profiles|mozilla/firefox(?!/Profiles/))/([^/]+)/$|(?:^|/)(profile\.[^/]+)/$", re.IGNORECASE
)


def extract_profile_from_path(path: str) -> Optional[str]:
    """
    The profile name of a cache file, None if its path names no profile.

    The lookup of the other Firefox extractors decides (Firefox, Tor Browser,
    the forks), so that a cache and the history of a profile have the same name
    (#247). The search takes every ``cache2`` folder, also that of another
    program: there the profile is the folder directly above ``cache2``, not a
    folder below any ``Profiles`` higher up.

    Args:
        path: Full path of a file in a ``cache2`` folder

    Returns:
        Profile name as written in the path, or None
    """
    match = _CACHE_FOLDER.match(path)
    if match is None:
        return None
    folder = match.group(1)
    # With "cache2" as the file, so that no part of the cache is the profile
    profile = browser_profile_from_path(f"{folder}cache2")
    # Not the "Default" of a file in the root of a fork, which is no folder
    if profile is not None and f"/{profile}/" in f"/{folder}":
        return profile
    match = _OTHER_PROFILE.search(folder)
    return (match.group(1) or match.group(2)) if match else None


# What the extractor writes itself into the folder of a run. A copy of an
# evidence file never gets one of these names: the manifest would replace
# the copy, or the copy would replace a part of the manifest.
RUN_FOLDER_OWN_NAMES = (
    "manifest.json",
    "manifest.partial.json",
    "manifest.part-*.jsonl",
    "carved_images",
)


_RUN_FOLDER_OWN_KEYS = tuple(name_key(pattern) for pattern in RUN_FOLDER_OWN_NAMES)


def is_run_folder_name(name: str) -> bool:
    """True for a name the extractor writes itself into the folder of a run.

    Compared as file systems that ignore case compare names (``name_key``).
    """
    key = name_key(name)
    return any(fnmatch.fnmatchcase(key, pattern) for pattern in _RUN_FOLDER_OWN_KEYS)


def free_output_name(output_dir: Path, source_name: str, used_names: Optional[UsedNames] = None) -> str:
    """
    The name for the copy of an evidence file in the folder of a run.

    The name of the evidence file, made one usable file name
    (``core.output_paths.safe_name``; a usable name stays as it is). It gets
    a counter (``name_1``, ``name_2``, ...) while the name

    - is one the extractor writes itself (``RUN_FOLDER_OWN_NAMES``),
    - was given to another file of this run (``used_names``), or
    - exists in the folder.

    The name is added to ``used_names``, which also keeps the counter the
    name has reached: many files with one name do not try the lower counters
    again. A caller with several threads holds its lock around the call.
    """
    base_name = safe_name(source_name, 200)
    base_key = name_key(base_name)
    counter = used_names.next_counter.get(base_key, 0) if used_names is not None else 0
    while True:
        name = f"{base_name}_{counter}" if counter else base_name
        if not (
            is_run_folder_name(name)
            or (used_names is not None and name_key(name) in used_names.names)
            or (output_dir / name).exists()
        ):
            break
        counter += 1
    if used_names is not None:
        used_names.names.add(name_key(name))
        used_names.next_counter[base_key] = counter + 1
    return name


def sanitize_filename(name: str, max_length: int = 200) -> str:
    """
    Sanitize filename for filesystem.

    Args:
        name: Original filename
        max_length: Maximum length

    Returns:
        Sanitized filename
    """
    # Remove/replace problematic characters
    for char in ['/', '\\', ':', '*', '?', '"', '<', '>', '|', '\x00']:
        name = name.replace(char, '_')

    # Truncate if needed
    if len(name) > max_length:
        name = name[:max_length]

    return name


def generate_output_filename(source_path: str, index: int = 0) -> str:
    """
    Generate output filename for extracted cache entry.

    Args:
        source_path: Source cache file path
        index: Optional index for uniqueness

    Returns:
        Output filename
    """
    # Use the cache entry filename (32-char hex hash)
    base_name = Path(source_path).name

    # Ensure uniqueness
    if index > 0:
        return f"{base_name}_{index}"

    return base_name
