"""
Shared utilities of the carvers (bulk_extractor, SwiftBeaver).

- ``extraction_info.json`` of an output folder: the run id of the output and
  the record of the program call
- the tool fields of an image manifest that is made at ingestion
"""

import json
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from core.logging import get_logger

LOGGER = get_logger("extractors._shared.carving.common")


# Written by the extraction of bulk_extractor and SwiftBeaver: the run id of
# the output (#168) and the record of the program call (#126)
EXTRACTION_INFO_NAME = "extraction_info.json"


def read_extraction_info(output_dir: Path) -> Dict[str, Any]:
    """``extraction_info.json`` of an output folder; {} when there is none
    or it cannot be read."""
    try:
        data = json.loads((output_dir / EXTRACTION_INFO_NAME).read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        if not isinstance(exc, FileNotFoundError):
            LOGGER.warning("Failed to read %s: %s", EXTRACTION_INFO_NAME, exc)
        return {}
    return data if isinstance(data, dict) else {}


def write_extraction_info(output_dir: Path, info: Dict[str, Any]) -> None:
    """Write ``extraction_info.json``; a failure is logged."""
    try:
        text = json.dumps(info, indent=2, default=str)
        output_dir.mkdir(parents=True, exist_ok=True)
        (output_dir / EXTRACTION_INFO_NAME).write_text(text, encoding="utf-8")
    except (OSError, TypeError, ValueError) as exc:
        LOGGER.warning("Failed to write %s: %s", EXTRACTION_INFO_NAME, exc)


def image_manifest_tool_fields(
    tool_name: str,
    tool_call: Optional[Dict[str, Any]],
) -> Tuple[Dict[str, Any], Dict[str, Any], List[str]]:
    """``tool``, the other keys and the notes of an image manifest that is
    made at ingestion, from the record of the tool call the extraction kept
    (``ToolCall.record`` in ``extraction_info.json``, issue #126).

    The other keys are ``process`` and ``tool_calls`` (the record, with the
    id of its process_log row); the caller adds them to the manifest. An
    output without a record (an earlier version) gets neither: ``tool`` has
    no path, version or arguments, and a note says that the call is not
    recorded.
    """
    if not isinstance(tool_call, dict):
        tool = {"name": tool_name, "version": None, "path": None, "arguments": None}
        note = (
            f"The {tool_name} call that made this output is not in extraction_info.json "
            "(output of an earlier version, or of an earlier run of the extractor): its "
            "command, version, exit code and stderr are not recorded here"
        )
        return tool, {}, [note]

    arguments = [str(part) for part in tool_call.get("arguments") or []]
    tool = {
        "name": tool_name,
        "version": tool_call.get("version"),
        "path": tool_call.get("path"),
        "arguments": arguments,
    }
    process: Dict[str, Any] = {"command": arguments}
    exit_code = tool_call.get("exit_code")
    if isinstance(exit_code, int) and not isinstance(exit_code, bool):
        process["returncode"] = exit_code
    process["stderr"] = tool_call.get("stderr") or ""
    return tool, {"process": process, "tool_calls": [tool_call]}, []
