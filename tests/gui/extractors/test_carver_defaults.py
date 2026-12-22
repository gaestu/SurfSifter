"""The settings of a carver nobody changed are the same everywhere (issue #189).

The settings widget and the extractor each had their own defaults. Both read
``defaults.py`` of the carver now: what the untouched widget hands over starts
the tool as a run without settings does.
"""
from __future__ import annotations

from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from extractors._shared.carving import defaults as carver_defaults
from extractors.carvers.bulk_extractor import defaults as bulk_extractor_defaults
from extractors.carvers.bulk_extractor.config_widget import BulkExtractorConfigWidget
from extractors.carvers.swiftbeaver import defaults as swiftbeaver_defaults
from extractors.carvers.swiftbeaver.config_widget import SwiftbeaverConfigWidget
from extractors.extractor_registry import ExtractorRegistry

pytestmark = pytest.mark.gui_offscreen

WIDGETS = {"bulk_extractor": BulkExtractorConfigWidget, "swiftbeaver": SwiftbeaverConfigWidget}


def _command(name: str, output_dir: Path, config: dict) -> list:
    """The command line of the tool for ``config``; the tool is not started."""
    tool = MagicMock(available=True, version="1.0", path=Path("/usr/bin") / name)
    callbacks = MagicMock()
    callbacks.is_cancelled.return_value = False
    module = f"extractors.carvers.{name}.extractor"
    with patch(f"{module}.discover_tools", return_value={name: tool}), \
            patch(f"{module}.run_streamed", side_effect=RuntimeError("not started")) as run:
        try:
            ExtractorRegistry().get(name).run_extraction(
                Path("/evidence/image.E01"), output_dir, {"evidence_id": 1, **config}, callbacks
            )
        except RuntimeError:
            pass
    return [str(part) for part in run.call_args.args[0].command]


@pytest.mark.parametrize("name", sorted(WIDGETS))
def test_the_untouched_widget_and_no_settings_run_the_same_command(qtbot, tmp_path, name):
    widget = WIDGETS[name]()
    qtbot.addWidget(widget)

    assert _command(name, tmp_path / name, widget.get_config()) == _command(name, tmp_path / name, {})


def test_the_widgets_show_the_defaults(qtbot):
    bulk, swift = BulkExtractorConfigWidget(), SwiftbeaverConfigWidget()
    qtbot.addWidget(bulk)
    qtbot.addWidget(swift)

    assert bulk.get_config() == {
        "scanners": list(bulk_extractor_defaults.SCANNERS), "carve_images": bulk_extractor_defaults.CARVE_IMAGES,
        "num_threads": carver_defaults.thread_count(), "output_reuse_policy": carver_defaults.OUTPUT_REUSE_POLICY,
    }
    config = swift.get_config()
    assert sorted(config.pop("image_types")) == sorted(swiftbeaver_defaults.IMAGE_TYPES)
    assert config == {
        "scan_urls": swiftbeaver_defaults.SCAN_URLS, "min_size_bytes": swiftbeaver_defaults.MIN_SIZE_BYTES,
        "num_workers": carver_defaults.thread_count(), "output_reuse_policy": carver_defaults.OUTPUT_REUSE_POLICY,
    }


def test_two_runs_without_settings_have_the_same_scanners(tmp_path):
    """The picture scanner was added to the list of defaults itself, for every later run."""
    first = _command("bulk_extractor", tmp_path / "a", {"carve_images": True, "num_threads": 1})
    without_pictures = _command("bulk_extractor", tmp_path / "a", {"carve_images": False, "num_threads": 1})

    assert "exif" in first and "exif" not in without_pictures
