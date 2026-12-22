"""Writes ``DIFFERENCES.<backend>.md`` (the backend is the first argument: duckdb, the default, or postgres): where the specs and Legend differ, from the last ``mvn test`` of that backend (``target/surefire-reports/<backend>``).

``uv run datafinder_legend_java/tools/differences_report.py`` after ``cd datafinder_legend_java && ./mvnw test``. A spec that fails in Legend is listed under what
Legend said, with its query and what it expected; the specs that are not translated are counted by the reason.
"""
from __future__ import annotations

import json
import re
import sys
import xml.etree.ElementTree as ET
from collections import defaultdict
from pathlib import Path

BACKEND = sys.argv[1] if len(sys.argv) > 1 else "duckdb"
HERE = Path(__file__).resolve().parents[1]
SPECS = HERE.parent / "datafinder_specs" / "specs"
REPORTS = HERE / "target" / "surefire-reports" / BACKEND  # each database writes its own reports (see the pom)


def _method(name: str) -> str:
    return "t_" + re.sub(r"\W", "_", name)


def _specs() -> dict[tuple[str, str], dict]:
    """(class of the group's test, method) -> the spec's JSON."""
    found = {}
    for path in SPECS.glob("*/*/*.json"):
        suite, group = path.parent.parent.name, path.parent.name
        cls = "".join(part.capitalize() for part in re.split(r"[_\W]+", f"{suite}_{group}")) + "Test"
        spec = json.loads(path.read_text(encoding="utf-8"))
        spec["_csv"] = path.with_suffix(".csv")
        spec["_group"] = f"{suite}/{group}"
        found[(cls, _method(spec["name"]))] = spec
    return found


def _category(message: str) -> str:
    if message.startswith("Error:"):
        return "The spec expects an error: Legend runs the query and gives rows"
    if message.startswith("Columns:") or "\nColumns:" in message:
        return "The result has other column names (and its rows, where they can be, are compared too)"
    if "can't be found in the relation" in message:
        return "Legend sorts by a column of the result only: the query sorts by a column that it does not give"
    if "multiplicity" in message or "Can't find a match for function" in message:
        return "Legend refuses a function of a property that can be missing, which the finder accepts"
    if message.startswith("Rows:"):
        return "Legend gives other rows"
    return "Another error from Legend"


def main() -> None:
    specs = _specs()
    failures: dict[str, list[tuple[dict, str]]] = defaultdict(list)
    passed = skipped = 0
    reasons: dict[str, int] = defaultdict(int)
    if not REPORTS.is_dir():
        sys.exit(f"no reports of a {BACKEND} run in {REPORTS}: run ./mvnw test{'' if BACKEND == 'duckdb' else ' -Dlegend.db=' + BACKEND} first")
    for report in sorted(REPORTS.glob("TEST-*.xml")):
        for case in ET.parse(report).getroot().iter("testcase"):
            cls = case.get("classname", "").split(".")[-1]
            spec = specs.get((cls, case.get("name", "")))
            skip = case.find("skipped")
            problem = case.find("failure") if case.find("failure") is not None else case.find("error")
            if skip is not None:
                skipped += 1
                reasons[skip.get("message") or "ignored"] += 1
            elif problem is not None:
                message = (problem.get("message") or problem.text or "").strip()
                message = re.sub(r"\s*- Context:.*", "", message).strip()
                if spec is not None:
                    failures[_category(message)].append((spec, message))
            else:
                passed += 1
    failed = sum(len(v) for v in failures.values())
    out = ["# Where the specs and Legend differ", "",
           "Written by `tools/differences_report.py` from the last `mvn test`: each spec that is translated runs in Legend (on " + ("DuckDB in the process" if BACKEND == "duckdb" else "PostgreSQL in a container") + "), and its "
           "columns and rows are compared with the CSV of the spec; a spec that expects an error passes when Legend refuses the query too, in whatever words. Queries run with Legend's `CORRECT_SQL_SUBSTRING_INDEXING` flag on, as its own test runner does (see the README). A failure is a difference, left as it is: the generator does not work around what Legend refuses.", "",
           f"- passed: {passed}", f"- different: {failed}", f"- not translated (ignored): {skipped}", ""]
    for category, items in sorted(failures.items(), key=lambda kv: -len(kv[1])):
        out += [f"## {category} ({len(items)})", ""]
        for spec, message in sorted(items, key=lambda i: i[0]["name"]):
            first = message.splitlines()[0] if message else ""
            out += [f"### `{spec['_group']}/{spec['name']}`", "", f"    {spec['query_text']}", ""]
            if first.startswith("Error"):
                out += [f"Legend: {first[:700]}", ""]
                continue
            out += [f"Legend: {first[:400]}", ""]
            if first.startswith("Columns") and "Rows:" not in message:
                out += ["Legend: the rows are the rows of the spec (compared by position)", ""]
            for line in message.splitlines()[1:]:
                if line.startswith(("Columns", "Rows")):
                    out += [f"Legend: {line[:400]}", ""]
    out += ["## Not translated", "", "These specs are not run in Legend yet: the query has no Pure spelling in the generator.", ""]
    for reason, n in sorted(reasons.items(), key=lambda kv: -kv[1]):
        out.append(f"- {n}: {reason}")
    (HERE / f"DIFFERENCES.{BACKEND}.md").write_text("\n".join(out) + "\n", encoding="utf-8")
    print(f"wrote {HERE / f'DIFFERENCES.{BACKEND}.md'}: {passed} passed, {failed} different, {skipped} not translated")


if __name__ == "__main__":
    sys.exit(main())
