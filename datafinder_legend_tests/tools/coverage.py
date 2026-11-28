"""Dev-time tool: how much of legend-engine's projection SQL tests have been ported.

Usage: uv run datafinder_legend_tests/tools/coverage.py [--missing] [path-prefix]

Compares the catalogue of Legend tests (extract_legend.py) with the ``source`` of every ported spec (in its JSON) and of every unsupported expectation (in the Python).
Unsupported expectations count as recorded, not ported. Only tests that project and assert SQL are counted, and not those Legend tags ToFix or AlloyOnly.
"""
from __future__ import annotations

import importlib
import pkgutil
import sys
from collections import defaultdict
from pathlib import Path

_REPO = Path(__file__).resolve().parents[2]
for src in ("datafinder_legend_tests/src", "datafinder_examples_tests/src", "datafinder/src", "model/src"):
    sys.path.insert(0, str(_REPO / src))
sys.path.insert(0, str(Path(__file__).parent))
from extract_legend import LEGEND_ROOT, extract_file  # noqa: E402

import datafinder_legend_tests  # noqa: E402
from datafinder_examples_tests.spec import FinderSpec  # noqa: E402


def ported_sources() -> dict[str, str]:
    """source -> 'ported' | 'unsupported' | 'deliberate' (not supported on purpose)"""
    from datafinder_legend_tests.legend_files import files, ported_specs
    found: dict[str, str] = {located_source(l): "ported" for l in ported_specs()}
    for mod in pkgutil.walk_packages(datafinder_legend_tests.__path__, "datafinder_legend_tests."):
        if not mod.name.endswith("_specs"):
            continue
        module = importlib.import_module(mod.name)
        for value in vars(module).values():
            if isinstance(value, FinderSpec):
                for e in value.expectations:
                    reason = e.skip_backends.get("duckdb", "")
                    if reason.startswith("unsupported") and e.source not in found:  # a test that is ported for one mapping and recorded for another is ported
                        found[e.source] = "deliberate" if "deliberately not supported" in reason else "unsupported"
    return found


def located_source(located) -> str:
    """The Legend test a ported spec is of: its ``source`` in the JSON of the spec."""
    from datafinder_legend_tests.legend_files import files
    return files(located).source


def main(argv: list[str]) -> None:
    show_missing = "--missing" in argv
    prefixes = [a for a in argv if not a.startswith("--")]
    done = ported_sources()
    per_file: dict[str, list[int]] = defaultdict(lambda: [0, 0, 0, 0])  # total, ported, unsupported, deliberately not supported
    missing: dict[str, list[str]] = defaultdict(list)
    for path in sorted(LEGEND_ROOT.rglob("*.pure")):
        rel = str(path.relative_to(LEGEND_ROOT))
        if prefixes and not any(rel.startswith(p) for p in prefixes):
            continue
        for t in extract_file(path, LEGEND_ROOT):
            if t["kind"] != "project" or not t["expected_sql"]:
                continue
            if "ToFix" in t["tags"] or "AlloyOnly" in t["tags"]:  # not ported on purpose: Legend does not pass it, or runs it only through its Alloy execution
                continue
            row = per_file[rel]
            row[0] += 1
            status = done.get(f"{rel}::{t['name']}")
            if status == "ported":
                row[1] += 1
            elif status == "unsupported":
                row[2] += 1
            elif status == "deliberate":
                row[3] += 1
            else:
                missing[rel].append(t["name"])
    total = [0, 0, 0, 0]
    for rel, row in per_file.items():
        if row[1] or row[2] or row[3] or prefixes:
            print(f"{rel:75} {row[1]:4} ported {row[2]:4} unsupported {row[3]:4} deliberate of {row[0]:4}")
        for i in range(4):
            total[i] += row[i]
        if show_missing:
            for name in missing[rel]:
                print(f"    - {name}")
    print(f"\nTOTAL: {total[1]} ported, {total[2]} recorded unsupported, {total[3]} deliberately not supported, of {total[0]} projection tests with SQL")


if __name__ == "__main__":
    main(sys.argv[1:])
