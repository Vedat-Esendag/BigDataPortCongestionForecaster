"""Everything under spark/ must run on Python 3.10, the Python of the Spark image.

The tests themselves run on a newer Python (spark/.python-version), so a 3.11+ feature passes
them and only fails inside the image: `from datetime import UTC` in jobs/load_cassandra.py did
exactly that. ruff (target py310 for spark/**) doesn't catch it either, because a missing
standard-library name is not a syntax error.

This reads every .py file under spark/ and fails on 3.10-incompatible syntax and on the 3.11+
standard-library names below.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

SPARK = Path(__file__).resolve().parents[1]
FILES = sorted(p for p in SPARK.rglob("*.py") if ".venv" not in p.parts)

# module -> names added in Python 3.11 or later
NEW_NAMES: dict[str, set[str]] = {
    "datetime": {"UTC"},
    "typing": {
        "Self",
        "LiteralString",
        "Never",
        "assert_never",
        "assert_type",
        "reveal_type",
        "Required",
        "NotRequired",
        "Unpack",
        "TypeVarTuple",
        "dataclass_transform",
    },
    "enum": {"StrEnum", "ReprEnum", "EnumCheck", "verify", "member", "nonmember"},
    "asyncio": {"TaskGroup", "timeout", "Runner"},
}
NEW_MODULES = {"tomllib", "wsgiref.types"}
NEW_BUILTINS = {"ExceptionGroup", "BaseExceptionGroup"}


def problems(source: str, filename: str = "<test>") -> list[str]:
    """The 3.11+ features used in `source`, as "line: what" strings."""
    try:
        tree = ast.parse(source, filename, feature_version=(3, 10))
    except SyntaxError as error:
        return [f"{error.lineno}: syntax newer than 3.10 ({error.msg})"]
    found = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            found += [
                f"{node.lineno}: import {a.name}" for a in node.names if a.name in NEW_MODULES
            ]
        elif isinstance(node, ast.ImportFrom) and node.module:
            if node.module in NEW_MODULES:
                found.append(f"{node.lineno}: from {node.module} import ...")
            new = NEW_NAMES.get(node.module, set())
            found += [
                f"{node.lineno}: from {node.module} import {a.name}"
                for a in node.names
                if a.name in new
            ]
        elif isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name):
            if node.attr in NEW_NAMES.get(node.value.id, set()):
                found.append(f"{node.lineno}: {node.value.id}.{node.attr}")
        elif isinstance(node, ast.Name) and node.id in NEW_BUILTINS:
            found.append(f"{node.lineno}: {node.id}")
    return found


@pytest.mark.parametrize("path", FILES, ids=lambda p: str(p.relative_to(SPARK)))
def test_runs_on_python_310(path):
    assert problems(path.read_text(), str(path)) == []


@pytest.mark.parametrize(
    "source",
    [
        "from datetime import UTC, datetime",
        "import datetime\nx = datetime.UTC",
        "import tomllib",
        "from typing import Self",
        "from enum import StrEnum",
        "raise ExceptionGroup('x', [])",
        "try:\n    pass\nexcept* ValueError:\n    pass",
    ],
)
def test_the_check_finds_3_11_features(source):
    assert problems(source)


def test_the_check_accepts_3_10_code():
    assert problems("from datetime import datetime, timezone\nx = timezone.utc") == []
