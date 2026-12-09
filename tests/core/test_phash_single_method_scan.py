"""
One method for the perceptual hash: ``core.phash.compute_phash`` (#164).

``images.phash`` is compared by Find Similar and Clusters. A hash made with
another function of ``imagehash`` cannot be compared with it: the Chromium
Cache used ``imagehash.phash`` and its pictures never matched the same
picture of another source. So no code of ``src/`` outside ``core/phash.py``
calls a hash function of ``imagehash``. The scan at the end fails on such a
call: through the module (also under another name, and also when the
module is taken from another module, ``from core.phash import imagehash``),
through ``from imagehash import ...``, through ``getattr``, and on importing
the module by its name as a string (``importlib.import_module``,
``__import__``), whose use the scan cannot follow.

The scan finds these usual ways of writing such a call; it is not a proof.
Code that reaches the module in another way is not seen, for example: the
module reached through another module by attribute (``core.phash.imagehash``)
or by ``from core.phash import *``, an alias made by assignment, a function
name in ``getattr`` that is not a literal, access through ``__dict__`` or
``vars()``, a module object handed in from outside, and a name of the module
built at run time.
"""
from __future__ import annotations

import ast
from pathlib import Path
from typing import List, Tuple

import pytest

SRC = Path(__file__).resolve().parents[2] / "src"

# The one place that computes the hash
ALLOWED = {"core/phash.py"}

# The hash functions of imagehash (functions that make an ImageHash from a picture)
HASH_FUNCTIONS = {
    "average_hash",
    "colorhash",
    "crop_resistant_hash",
    "dhash",
    "dhash_vertical",
    "phash",
    "phash_simple",
    "whash",
}


def _is_imagehash(module: str) -> bool:
    return module == "imagehash" or module.startswith("imagehash.")


def find_hash_calls(source: str) -> List[Tuple[int, str]]:
    """Places in ``source`` that use a hash function of imagehash: (line, what)."""
    tree = ast.parse(source)
    aliases = set()
    found: List[Tuple[int, str]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if _is_imagehash(alias.name):
                    aliases.add(alias.asname or alias.name.split(".", 1)[0])
        elif isinstance(node, ast.ImportFrom):
            # The module taken from any module (core/phash.py binds the name)
            for alias in node.names:
                if alias.name == "imagehash":
                    aliases.add(alias.asname or alias.name)
            if node.module and _is_imagehash(node.module) and node.level == 0:
                for alias in node.names:
                    if alias.name in HASH_FUNCTIONS or alias.name == "*":
                        found.append((node.lineno, f"from {node.module} import {alias.name}"))
        elif isinstance(node, ast.Call):
            func = node.func
            name = func.id if isinstance(func, ast.Name) else func.attr if isinstance(func, ast.Attribute) else ""
            if name in ("import_module", "__import__") and node.args:
                first = node.args[0]
                if isinstance(first, ast.Constant) and isinstance(first.value, str) and _is_imagehash(first.value):
                    found.append((node.lineno, f"{name}({first.value!r})"))
    for node in ast.walk(tree):
        if (isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name)
                and node.value.id in aliases and node.attr in HASH_FUNCTIONS):
            found.append((node.lineno, f"{node.value.id}.{node.attr}"))
        elif (isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "getattr"
                and len(node.args) >= 2 and isinstance(node.args[0], ast.Name) and node.args[0].id in aliases
                and isinstance(node.args[1], ast.Constant) and node.args[1].value in HASH_FUNCTIONS):
            found.append((node.lineno, f"getattr({node.args[0].id}, {node.args[1].value!r})"))
    return sorted(found)


# --- the scan itself ----------------------------------------------------------

# The two places of the Chromium Cache before #164, as they were
OLD_CHROMIUM_CACHE = '''
def carve_and_hash_image(body, output_dir, entry, run_id):
    phash = None
    try:
        from PIL import Image
        import imagehash
        from core.image_codecs import ensure_pillow_heif_registered

        ensure_pillow_heif_registered()
        img = Image.open(io.BytesIO(body))
        phash = str(imagehash.phash(img))
    except Exception as e:
        LOGGER.debug("pHash computation failed for %s: %s", entry.url, e)
'''


@pytest.mark.parametrize(
    "source, expected",
    [
        pytest.param(OLD_CHROMIUM_CACHE, [(11, "imagehash.phash")], id="old_chromium_cache"),
        pytest.param("import imagehash as ih\nh = ih.dhash(img)\n", [(2, "ih.dhash")], id="alias"),
        pytest.param("import imagehash\nf = imagehash.average_hash\n", [(2, "imagehash.average_hash")], id="no_call"),
        pytest.param("from imagehash import whash\n", [(1, "from imagehash import whash")], id="from_import"),
        pytest.param("from imagehash import phash as p\n", [(1, "from imagehash import phash")], id="from_alias"),
        pytest.param("from imagehash import *\n", [(1, "from imagehash import *")], id="star"),
        pytest.param("import imagehash\nh = getattr(imagehash, 'colorhash')(img)\n",
                     [(2, "getattr(imagehash, 'colorhash')")], id="getattr"),
        pytest.param("import importlib\nm = importlib.import_module('imagehash')\n",
                     [(2, "import_module('imagehash')")], id="import_module"),
        pytest.param("m = __import__('imagehash')\n", [(1, "__import__('imagehash')")], id="dunder_import"),
        pytest.param("def f(img):\n    import imagehash\n    return imagehash.crop_resistant_hash(img)\n",
                     [(3, "imagehash.crop_resistant_hash")], id="in_function"),
        pytest.param("from core.phash import imagehash\nimagehash.phash(img)\n",
                     [(2, "imagehash.phash")], id="module_from_core_phash"),
        pytest.param("from ..phash import imagehash as ih\nih.dhash(img)\n",
                     [(2, "ih.dhash")], id="module_from_relative_import"),
    ],
)
def test_the_scan_finds_a_second_hash_method(source, expected):
    assert find_hash_calls(source) == expected


@pytest.mark.parametrize(
    "source",
    [
        pytest.param("import imagehash\nh = imagehash.hex_to_hash(text)\n", id="hex_to_hash"),
        pytest.param("from imagehash import hex_to_hash, ImageHash\n", id="from_other_names"),
        pytest.param("from core.phash import compute_phash\nh = compute_phash(path)\n", id="compute_phash"),
        pytest.param("from core import phash\nh = phash.compute_phash(path)\n", id="core_phash_module"),
        pytest.param("def phash(x):\n    return x\nphash(img)\nother.phash(img)\n", id="other_phash"),
        pytest.param("from extractors import imagehash_like\nimagehash_like.phash(img)\n", id="other_module"),
    ],
)
def test_the_scan_leaves_other_code_alone(source):
    assert find_hash_calls(source) == []


def test_the_list_holds_hash_functions_of_imagehash():
    imagehash = pytest.importorskip("imagehash")
    for name in sorted(HASH_FUNCTIONS):
        assert callable(getattr(imagehash, name, None)), name


def test_core_phash_is_the_place_that_computes_the_hash():
    """The one allowed place uses the method: the exception is not empty."""
    found = find_hash_calls((SRC / "core" / "phash.py").read_text(encoding="utf-8"))
    assert [what for _line, what in found] == ["imagehash.average_hash"]


def test_no_code_outside_core_phash_calls_a_hash_function_of_imagehash():
    found = []
    for path in sorted(SRC.rglob("*.py")):
        relative = path.relative_to(SRC).as_posix()
        if relative in ALLOWED:
            continue
        for line, what in find_hash_calls(path.read_text(encoding="utf-8")):
            found.append(f"src/{relative}:{line}: {what}")
    assert found == [], (
        "Compute a perceptual hash with core.phash.compute_phash; another method cannot be "
        "compared with the hashes of the other sources:\n" + "\n".join(found)
    )
