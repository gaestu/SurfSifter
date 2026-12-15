"""Every picture in ``src/`` is opened by ``core.image_codecs.open_picture`` (#231).

Pillow chooses its decoder by the content of a file, and some of its plugins
start a program (EPS starts Ghostscript). ``open_picture`` opens a picture only
in the formats of ``PICTURE_FORMATS``. This scan fails on any other way to
open a file with Pillow:

- ``Image.open``, also through an alias of ``PIL.Image`` (``from PIL import
  Image as PILImage``, ``import PIL.Image as PILImage``, ``PIL.Image.open``),
  a reference to it without a call (``opener = Image.open``) and
  ``getattr(Image, "open")``. A name ``Image`` imported from any module counts
  as ``PIL.Image`` (``core.image_codecs`` has one);
- ``from PIL.Image import open`` (or ``*``);
- ``ImageFile.Parser``, which identifies the format with every plugin too;
- an import of a Pillow plugin module (``PIL.EpsImagePlugin``,
  ``from PIL import EpsImagePlugin``), whose classes open a file without
  ``Image.open``.

The one allowed place is the call in ``open_picture``, and it must pass
``formats=`` with a value that is not ``None``. What the scan cannot see: a
module reached through ``importlib`` or ``__import__``, a name bound to the
module by an assignment (``I = Image``), and a library that opens a file with
Pillow by itself (none of the application's libraries is given a file from the
evidence: the reports embed JPEG thumbnails made by ``open_picture``).
"""

from __future__ import annotations

import ast
from pathlib import Path
from typing import List, Optional, Set, Tuple

import pytest


SRC = Path(__file__).resolve().parents[2] / "src"
ALLOWED_FILE = Path("core/image_codecs.py")
ALLOWED_FUNCTION = "open_picture"


def _names_bound(tree: ast.AST) -> Tuple[Set[str], Set[str], Set[str]]:
    """Names bound to the module ``PIL.Image``, to ``PIL``, and to ``PIL.ImageFile``."""
    image: Set[str] = set()
    pil: Set[str] = set()
    image_file: Set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            for alias in node.names:
                if alias.name == "Image":
                    image.add(alias.asname or "Image")
                elif alias.name == "ImageFile" and node.module == "PIL":
                    image_file.add(alias.asname or "ImageFile")
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "PIL.Image" and alias.asname:
                    image.add(alias.asname)
                elif alias.name == "PIL.ImageFile" and alias.asname:
                    image_file.add(alias.asname)
                elif alias.name.split(".")[0] == "PIL" and not alias.asname:
                    pil.add("PIL")
                elif alias.name == "PIL" and alias.asname:
                    pil.add(alias.asname)
    return image, pil, image_file


def _is_module(node: ast.AST, names: Set[str], pil: Set[str], submodule: str) -> bool:
    """``node`` is a name of the module, or ``PIL.<submodule>``."""
    if isinstance(node, ast.Name):
        return node.id in names
    return (
        isinstance(node, ast.Attribute)
        and node.attr == submodule
        and isinstance(node.value, ast.Name)
        and node.value.id in pil
    )


def _enclosing_functions(tree: ast.AST) -> dict:
    """The name of the function each node is in (None at module level)."""
    owner: dict = {}

    def visit(node: ast.AST, function: Optional[str]) -> None:
        for child in ast.iter_child_nodes(node):
            name = child.name if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef)) else function
            owner[id(child)] = name
            visit(child, name)

    visit(tree, None)
    return owner


def find_openers(source: str) -> List[Tuple[int, str, Optional[str], Optional[ast.Call]]]:
    """Every place in ``source`` that opens a file with Pillow.

    Returns ``(line, text, enclosing function, call)``; ``call`` is the call
    of ``Image.open`` where the place is one, else None.
    """
    tree = ast.parse(source)
    image, pil, image_file = _names_bound(tree)
    owner = _enclosing_functions(tree)
    calls = {
        id(node.func): node for node in ast.walk(tree) if isinstance(node, ast.Call)
    }
    found: List[Tuple[int, str, Optional[str], Optional[ast.Call]]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute):
            if node.attr == "open" and _is_module(node.value, image, pil, "Image"):
                found.append((node.lineno, ast.unparse(node), owner.get(id(node)), calls.get(id(node))))
            elif node.attr == "Parser" and _is_module(node.value, image_file, pil, "ImageFile"):
                found.append((node.lineno, ast.unparse(node), owner.get(id(node)), None))
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name.startswith("PIL.") and alias.name.endswith("ImagePlugin"):
                    found.append((node.lineno, f"import {alias.name}", owner.get(id(node)), None))
        elif isinstance(node, ast.ImportFrom):
            module = node.module or ""
            plugins = [
                alias.name for alias in node.names
                if (module == "PIL" and alias.name.endswith("ImagePlugin"))
            ]
            if module.startswith("PIL.") and module.endswith("ImagePlugin"):
                plugins.append(module)
            for name in plugins:
                found.append((node.lineno, f"Pillow plugin {name}", owner.get(id(node)), None))
            if node.module == "PIL.Image" and any(a.name in {"open", "*"} for a in node.names):
                found.append((node.lineno, f"from PIL.Image import {node.names[0].name}", owner.get(id(node)), None))
            if node.module == "PIL.ImageFile" and any(a.name in {"Parser", "*"} for a in node.names):
                found.append((node.lineno, f"from PIL.ImageFile import {node.names[0].name}", owner.get(id(node)), None))
        elif (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "getattr"
            and len(node.args) >= 2
            and isinstance(node.args[1], ast.Constant)
            and node.args[1].value == "open"
            and _is_module(node.args[0], image, pil, "Image")
        ):
            found.append((node.lineno, ast.unparse(node), owner.get(id(node)), None))
    return sorted(found, key=lambda item: item[0])


def test_every_picture_is_opened_by_open_picture() -> None:
    wrong: List[str] = []
    allowed: List[Tuple[int, str, Optional[str], Optional[ast.Call]]] = []
    for path in sorted(SRC.rglob("*.py")):
        rel = path.relative_to(SRC)
        for line, text, function, call in find_openers(path.read_text(encoding="utf-8")):
            if rel == ALLOWED_FILE and function == ALLOWED_FUNCTION and call is not None:
                allowed.append((line, text, function, call))
            else:
                wrong.append(f"src/{rel.as_posix()}:{line}: {text}")

    assert not wrong, (
        "open a picture with core.image_codecs.open_picture, not with Pillow directly "
        "(#231):\n" + "\n".join(wrong)
    )
    assert len(allowed) == 1, f"expected the one Image.open in {ALLOWED_FUNCTION}, found {len(allowed)}"
    formats = [keyword.value for keyword in allowed[0][3].keywords if keyword.arg == "formats"]
    assert formats, "open_picture must pass formats= to Image.open"
    assert not (isinstance(formats[0], ast.Constant) and formats[0].value is None), (
        "open_picture must not pass formats=None: Pillow then tries every plugin"
    )


# --- the scan finds what it must ------------------------------------------------


@pytest.mark.parametrize(
    "source",
    [
        "from PIL import Image\nImage.open(p)\n",
        "from PIL import Image\nwith Image.open(p) as img:\n    pass\n",
        "from PIL import Image as PILImage\nPILImage.open(p)\n",
        "import PIL.Image as PILImage\nPILImage.open(p)\n",
        "import PIL.Image\nPIL.Image.open(p)\n",
        "import PIL\nPIL.Image.open(p)\n",
        "from PIL import Image\nopener = Image.open\n",
        "from PIL import Image\ngetattr(Image, 'open')(p)\n",
        "from PIL.Image import open as pil_open\npil_open(p)\n",
        "from PIL.Image import *\n",
        "def f(p):\n    from PIL import Image\n    return Image.open(p)\n",
        "from PIL import ImageFile\nparser = ImageFile.Parser()\n",
        "from PIL.ImageFile import Parser\n",
        "from core.image_codecs import Image\nImage.open(p)\n",
        "from PIL import EpsImagePlugin\nEpsImagePlugin.EpsImageFile(p)\n",
        "import PIL.EpsImagePlugin\n",
        "from PIL.EpsImagePlugin import EpsImageFile\n",
    ],
)
def test_scan_finds_a_direct_open(source: str) -> None:
    assert find_openers(source)


@pytest.mark.parametrize(
    "source",
    [
        "from core.image_codecs import open_picture\nwith open_picture(p) as img:\n    pass\n",
        "from PIL import Image\nImage.new('RGB', (1, 1))\n",
        "from PIL import ImageFile\nImageFile.LOAD_TRUNCATED_IMAGES = False\n",
        "with open(p, 'rb') as fh:\n    pass\n",
        "import io\nio.open(p)\n",
        "from pathlib import Path\nPath(p).open('rb')\n",
        "from PySide6.QtGui import QImage\nQImage.load(p)\n",
        "from PIL import ImageOps\nImageOps.exif_transpose(img)\n",
    ],
)
def test_scan_leaves_other_code_alone(source: str) -> None:
    assert find_openers(source) == []


def test_scan_sees_the_enclosing_function_and_formats() -> None:
    source = (
        "from PIL import Image\n"
        "def open_picture(source):\n"
        "    return Image.open(source, formats=('JPEG',))\n"
    )
    [(line, _text, function, call)] = find_openers(source)
    assert (line, function) == (3, "open_picture")
    assert call is not None and [k.arg for k in call.keywords] == ["formats"]
