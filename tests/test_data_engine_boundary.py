"""The data side of ms_flow stands without the engine: a split stays possible."""
import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1] / "src" / "ms_flow"


def test_data_and_database_do_not_import_the_engine():
    found = []
    for folder in ("core/data", "core/database"):
        for path in (ROOT / folder).rglob("*.py"):
            for node in ast.walk(ast.parse(path.read_text())):
                names = ([node.module or ""] if isinstance(node, ast.ImportFrom)
                         else [a.name for a in node.names] if isinstance(node, ast.Import) else [])
                found += [f"{path.relative_to(ROOT)}:{node.lineno} {n}" for n in names
                          if n == "ms_flow.engine" or n.startswith("ms_flow.engine.")]
    assert not found, found
