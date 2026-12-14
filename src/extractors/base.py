"""
Base extractor interface for modular extraction system.
"""

from abc import ABC, abstractmethod
from typing import Optional, Dict, Any, List
from pathlib import Path
from dataclasses import dataclass, field
from PySide6.QtWidgets import QWidget

from .callbacks import ExtractorCallbacks
from core.app_version import get_app_version


@dataclass
class ExtractorMetadata:
    """
    Metadata about an extractor module.

    Attributes:
        name: Internal identifier (e.g., "bulk_extractor")
        display_name: UI display name (e.g., "bulk_extractor")
        description: Short description for UI
        category: Category for grouping ("forensic_tools" | "browser" | "system")
        version: Module version string
        requires_tools: External tools needed (e.g., ["bulk_extractor", "foremost"])
        can_extract: Whether module has extraction phase
        can_ingest: Whether module has ingestion phase
    """
    name: str
    display_name: str
    description: str
    category: str
    requires_tools: List[str]
    can_extract: bool
    can_ingest: bool
    version: str = field(default_factory=get_app_version)


class BaseExtractor(ABC):
    """
    Base class for all extractor modules.

    Each module is responsible for:
    1. Declaring capabilities and requirements (metadata)
    2. Providing configuration UI (get_config_widget), only an extractor
       with options (has_configuration)
    3. Running extraction phase - write files (run_extraction)
    4. Running ingestion phase - load database (run_ingestion)
    5. Optionally a status row on its card (get_status_widget, default: none)

    Lifecycle:
        1. Registry discovers module
        2. UI builds the extractor's card (Configure button if has_configuration,
           state of the last run)
        3. User clicks "Run Extraction" → run_extraction() → write files
        4. User clicks "Ingest Results" → run_ingestion() → load database

    Example:
        class MyExtractor(BaseExtractor):
            @property
            def metadata(self):
                return ExtractorMetadata(
                    name="my_extractor",
                    display_name="My Extractor",
                    description="Does something useful",
                    category="forensic_tools",
                    requires_tools=["mytool"],
                    can_extract=True,
                    can_ingest=True
                )

            def can_run_extraction(self, evidence_fs):
                # Check if mytool is installed
                return True, ""

            def run_extraction(self, evidence_fs, output_dir, config, callbacks):
                # Run mytool, write output to output_dir
                callbacks.on_step("Running mytool")
                # ...
                return True

            def run_ingestion(self, output_dir, evidence_conn, evidence_id, config, callbacks):
                # Parse output files, insert into database
                callbacks.on_step("Parsing results")
                # ...
                return {"artifacts": 123}
    """

    # True for an extractor whose get_config_widget() returns a widget with
    # get_config(): the Extraction tab shows Configure only for such an
    # extractor, so that no widget is built just to find out whether there
    # is one. An extractor without options (the browser extractors, #162)
    # leaves it False and returns None from get_config_widget(); a run of it
    # always extracts the maximum.
    has_configuration: bool = False

    # ---------------------------------------------------------------------
    # Ingestion frame (issue #155)
    # ---------------------------------------------------------------------
    # The tables this extractor writes artifact rows into. Before the
    # extractor's own ingestion code runs, the frame deletes the extractor's
    # rows of the evidence in these tables, of every run: the latest
    # ingestion replaces the earlier ones. How the extractor's rows are told
    # apart is a property of the table (a ``discovered_by`` or
    # ``extractor_name`` column, or a table with one writer; see
    # ``core.database.helpers.ingestion_rows``). Not listed: ``images`` (one
    # row per picture, shared; the finds are in ``image_discoveries``) and
    # ``extracted_files`` (the list of what an extraction copied, kept per
    # run; only an extractor that writes that list during its ingestion
    # declares it). With ``extraction_warnings`` when the ingestion records
    # warnings. An extractor whose ingestion writes no rows leaves it empty.
    ingestion_tables: tuple = ()

    # The names this extractor writes into ``discovered_by`` (the value is
    # the name or starts with ``<name>:``). Empty: its registered name.
    ingestion_discovered_by: tuple = ()

    # Columns, by table, that this extractor fills with the time of the
    # ingestion (not with a value read from the evidence). They differ
    # between two ingestions of the same output, so they are left out when
    # a tag on a replaced row looks for the equal new row.
    ingestion_not_compared: dict = {}

    def ingestion_tables_for(self, config: Dict[str, Any]) -> tuple:
        """The tables one ingestion writes, given its configuration.

        Default: ``ingestion_tables``. An extractor whose configuration
        chooses what an ingestion imports (Bulk Extractor: which kinds of
        artifacts) returns the tables of what is imported, so that the
        earlier rows of the kinds left out stay.
        """
        return tuple(self.ingestion_tables)

    def __init_subclass__(cls, **kwargs) -> None:
        """Put the ingestion frame around the ``run_ingestion`` of every extractor class.

        So no extractor runs an ingestion without the frame: one
        transaction, the latest run replaces the earlier rows of the
        extractor, and the result says what happened (issue #155; see
        ``extractors._shared.ingestion_frame``).
        """
        super().__init_subclass__(**kwargs)
        method = cls.__dict__.get("run_ingestion")
        if callable(method) and not getattr(method, "__isabstractmethod__", False):
            from ._shared.ingestion_frame import ingestion_frame

            cls.run_ingestion = ingestion_frame(method)

    @property
    @abstractmethod
    def metadata(self) -> ExtractorMetadata:
        """
        Return module metadata.

        Returns:
            ExtractorMetadata describing this module
        """
        pass

    @property
    def downstream_extractors(self) -> List[str]:
        """
        Return list of extractor names whose ingestion should be triggered
        after this extractor's extraction succeeds.

        Override in extractors that produce output consumed by ingest-only extractors.
        Default returns empty list (no downstream dependencies).
        """
        return []

    @abstractmethod
    def can_run_extraction(self, evidence_fs) -> tuple[bool, str]:
        """
        Check if extraction can run on this evidence.

        Verifies:
        - Required tools are installed
        - Evidence format is supported
        - Dependencies are met

        Args:
            evidence_fs: Evidence filesystem (pytsk3 FS or mounted path)

        Returns:
            Tuple of (can_run, reason_if_not)

        Example:
            return True, ""
            return False, "bulk_extractor not installed"
            return False, "Evidence is not a disk image"
        """
        pass

    @abstractmethod
    def can_run_ingestion(self, output_dir: Path) -> tuple[bool, str]:
        """
        Check if ingestion can run (output files exist).

        Verifies:
        - Output directory exists
        - Expected output files are present
        - Files are not corrupted

        Args:
            output_dir: Directory where extraction wrote output files

        Returns:
            Tuple of (can_run, reason_if_not)

        Example:
            return True, ""
            return False, "No output files found"
            return False, "url.txt is empty"
        """
        pass

    @abstractmethod
    def get_config_widget(self, parent: QWidget) -> Optional[QWidget]:
        """
        Return configuration widget or None if no config needed.

        None for an extractor without options; a widget only for an
        extractor with ``has_configuration`` True (the two must agree).

        Widget should:
        - Allow user to configure extractor settings
        - Emit configChanged signal when settings change
        - Provide get_config() method returning dict

        Args:
            parent: Parent widget for Qt hierarchy

        Returns:
            Configuration widget or None

        Example:
            return BulkExtractorConfigWidget(parent)
            return None  # No configuration needed
        """
        pass

    def get_status_widget(
        self,
        parent: QWidget,
        output_dir: Path,
        evidence_conn,
        evidence_id: int
    ) -> Optional[QWidget]:
        """
        Return a status row for the extractor's card, or None.

        The default is None: the card shows the state of the last run by
        itself, and the results of every run are in Audit → Statistics.
        Override this only for an extractor that has more to show on its
        card than the last run, and add its name to STATUS_ROW_EXTRACTORS
        in app/features/extraction/tab.py; the Extraction tab asks no other
        extractor. File List is the only one today.

        Args:
            parent: Parent widget for Qt hierarchy
            output_dir: Directory where output files are/will be
            evidence_conn: SQLite connection to evidence database
            evidence_id: Evidence ID in database

        Returns:
            Status widget, or None for no status row
        """
        return None

    def output_run_id(self, output_dir: Path) -> Optional[str]:
        """
        The run id of the extraction whose output is in ``output_dir``, or
        None when the output does not say (issue #168).

        An ingestion belongs to that run: its process_log row and its rows
        take this id (the worker passes it in ``config["run_id"]``). By
        default the ``run_id`` of the last run's manifest; an extractor that
        keeps its run id elsewhere returns it from there.
        """
        from ._shared.output_reuse import manifest_run_id

        return manifest_run_id(output_dir)

    @abstractmethod
    def get_output_dir(self, case_root: Path, evidence_label: str, config: Optional[Dict[str, Any]] = None) -> Path:
        """
        Return output directory for this extractor's files.

        Convention:
            {case_root}/evidences/{evidence_label}/{extractor_name}/

        Some extractors support custom extractor names via config to differentiate
        between multiple runs (e.g., image_carving_foremost, image_carving_scalpel).

        Args:
            case_root: Root directory of case workspace
            evidence_label: Evidence label/slug (e.g., "test-local-win11", "4dell-latitude-cpi")
            config: Optional configuration dict (may contain 'extractor_name' key)

        Returns:
            Path to output directory

        Example:
            return case_root / "evidences" / evidence_label / "bulk_extractor"
        """
        pass

    @abstractmethod
    def run_extraction(
        self,
        evidence_fs,
        output_dir: Path,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks
    ) -> bool:
        """
        Run extraction phase (write output files only, no database writes).

        Responsibilities:
        - Run external tools or internal logic
        - Write output files to output_dir
        - Report progress via callbacks
        - Handle cancellation
        - Clean up on failure

        Args:
            evidence_fs: Evidence filesystem (pytsk3 FS or mounted path)
            output_dir: Where to write output files (already created)
            config: The run context (evidence id, label and connection, run
                id) and, with has_configuration, the get_config() of the widget
            callbacks: Progress/log/error callbacks

        Returns:
            True if successful, False if failed

        Example:
            callbacks.on_step("Running bulk_extractor")
            callbacks.on_log("Starting extraction with 16 threads")

            # Run tool
            result = subprocess.run([...])

            if callbacks.is_cancelled():
                callbacks.on_log("Cancelled by user", "warning")
                return False

            if result.returncode != 0:
                callbacks.on_error("Tool failed", result.stderr)
                return False

            callbacks.on_log(f"Wrote {count} files to {output_dir}")
            return True
        """
        pass

    @abstractmethod
    def run_ingestion(
        self,
        output_dir: Path,
        evidence_conn,
        evidence_id: int,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks
    ) -> Dict[str, int]:
        """
        Run ingestion phase (load files into database).

        The method of every extractor class runs inside the ingestion frame
        (``extractors._shared.ingestion_frame``, issue #155), which
        ``BaseExtractor`` puts around it. The caller gets an
        ``IngestionResult`` with a status and the counts; the method itself
        only has to do the following.

        Responsibilities:
        - Parse output files from output_dir
        - Insert records into evidence database, into the tables named in
          ``ingestion_tables``. The earlier rows of the extractor in these
          tables are already deleted when the method starts; it does not
          delete rows itself.
        - Report progress via callbacks
        - Stop when ``callbacks.is_cancelled()`` says so (return or break):
          the frame rolls everything back
        - Say what could not be ingested: ``callbacks.on_error`` for each
          file that is missing or could not be read or written, or a
          ``failed_files`` count in the returned dict. With rows written
          the ingestion then ends ``partial``, without any row ``error``.
          Rows that only list the files of the run do not make it
          ``partial`` on their own: warnings and the list of carved files
          (``extracted_files``) never count, and Browser Inventory rows
          (``browser_cache_inventory``) alone end ``error`` when the
          extractor has earlier rows, which then stay.
        - Raise, or return ``False``, when the ingestion cannot be done at
          all: the frame rolls everything back and the rows of an earlier
          ingestion stay

        Commits and rollbacks inside the frame: a ``commit()`` on
        ``evidence_conn`` only closes a unit, and a ``rollback()`` goes back
        to the last closed unit; nothing reaches the database file before
        the frame commits. The insert helpers commit on their own, so a
        rollback after a failed file does NOT take back what a helper
        committed before. Write the rows of one source file inside
        ``extractors._shared.file_unit.file_unit``: a file that fails is
        then taken back as a whole, and the method goes on with the next
        one. ``executescript`` cannot be used on ``evidence_conn``, and the
        method must not open a second connection to the evidence database.

        Values other than the extractor's own name in ``discovered_by`` are
        declared in ``ingestion_discovered_by``.

        Args:
            output_dir: Where output files are located
            evidence_conn: SQLite connection to evidence database
            evidence_id: Evidence ID to associate records with
            config: Configuration dict (which artifacts to ingest, etc.)
            callbacks: Progress/log/error callbacks

        Returns:
            Dictionary of artifact counts ingested (kept in the
            ``IngestionResult`` for the log; the counts shown are counted by
            the frame in the database)

        Example:
            callbacks.on_step("Parsing url.txt")

            manifest = output_dir / "manifest.json"
            if not manifest.exists():
                callbacks.on_error("Manifest not found", str(manifest))
                return {"urls": 0}

            urls = []
            with open(output_dir / "url.txt") as f:
                for line in f:
                    if callbacks.is_cancelled():
                        return {"urls": 0}
                    urls.append(parse_url(line))

            callbacks.on_step("Writing to database")
            insert_urls(evidence_conn, evidence_id, urls)

            callbacks.on_log(f"Ingested {len(urls)} URLs")
            return {"urls": len(urls)}
        """
        pass
