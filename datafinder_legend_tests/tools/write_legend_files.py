"""Dev-time: write the files of a ported Legend test (see legend_files.py) from Legend.

Usage: uv run datafinder_legend_tests/tools/write_legend_files.py [new | json]

    new     the files of each ported spec that has none: its JSON, the CSV of the rows Legend's test gives, and the SQL it asserts (``<name>.legend.sql``).
            The Legend test is the one of the name in the Pure file that the docstring of the spec's module names (``Ported from ... ``tds/tests/testTDSJoin.pure```).
    json    the JSON of every ported spec again where its query, finder or mapping changed in the Python; the rest of the file is kept as it is.

The rows are Legend's own: Legend's SQL run on H2 as Legend runs it (see h2.py), and when the test gives an H2 form of the SQL (``assertEqualsH2Compatible``) that is the
one run. Where the test also asserts rows (tools/extract_rows.py) they must be the rows H2 gives, or a whole result it asserts is used. The files are then the master of
what the spec expects: edit them, not this tool's output. Add what the finder differs in to ``known_gaps`` in the JSON (the keys are in legend.py).
"""
from __future__ import annotations

import json
import sys
from collections import defaultdict
from pathlib import Path

_REPO = Path(__file__).resolve().parents[2]
for src in ("datafinder_legend_tests/src", "datafinder_examples_tests/src", "datafinder/src", "model/src"):
    sys.path.insert(0, str(_REPO / src))
sys.path.insert(0, str(Path(__file__).parent))

import h2  # noqa: E402
import h2_rows  # noqa: E402
import legend_data  # noqa: E402
from extract_legend import LEGEND_ROOT, extract_file  # noqa: E402

from datafinder_examples_tests import query_json, typed_csv  # noqa: E402
from datafinder_legend_tests.asserted import check, claims_of  # noqa: E402
from datafinder_legend_tests.data_sets import FILE_DATA  # noqa: E402
from datafinder_legend_tests.legend_files import GENERATED, SPECS, Located, ported_specs, pure_file_of  # noqa: E402
from datafinder_legend_tests.results import canonical_rows  # noqa: E402


def _json(document: dict) -> str:
    """The document with a key on each line, and the query tree, which is deep, on one line."""
    lines = []
    for key, value in document.items():
        compact = key == "query"
        text = json.dumps(value, ensure_ascii=False, separators=(",", ":")) if compact else json.dumps(value, ensure_ascii=False, indent=2)
        lines.append(f"  {json.dumps(key)}: {text.replace(chr(10), chr(10) + '  ')}")
    return "{\n" + ",\n".join(lines) + "\n}\n"


def _normal(sql: str) -> str:
    return " ".join(sql.split())


def _from_claim(claim: dict, kinds: list[str]) -> list[list]:
    """The rows of a ``rows`` claim, each cell of the text Legend's test has made the value of its column's type."""
    rows = []
    for text in claim["rows"]:
        cells = text.split(claim["sep"], len(kinds) - 1) if "sep" in claim else list(text)
        rows.append([h2_rows.value(None if c == "" else c, kind) for c, kind in zip(cells, kinds)])
    return rows


def _types(kinds: list[str], rows: list[list]) -> list[str]:
    return [kind + ("[0..1]" if any(row[i] is None for row in rows) else "") for i, kind in enumerate(kinds)]


def _legend_sql(entries: list[dict]) -> str:
    """The SQL the test asserts, in the form the finder is compared with: the standard one when the test gives an H2 form and a standard one."""
    entry = entries[0]
    return entry["sql"][1] if entry["assert"] == "assertEqualsH2Compatible" and len(entry["sql"]) >= 2 else entry["sql"][0]


def write_new() -> None:
    new = [l for l in ported_specs() if not l.path(".json").is_file()]
    by_suite: dict[str, list[Located]] = defaultdict(list)
    for each in new:
        by_suite[each.suite].append(each)
    scripts = legend_data.data_files()
    problems: list[str] = []
    for suite, members in sorted(by_suite.items()):
        if not (SPECS / suite / "schema.sql").is_file():
            legend_data.write_suite_data(suite, scripts[suite])
        found = {}
        for each in members:
            file = pure_file_of(each.module)
            if file not in FILE_DATA and _in_query_package(file):
                problems.append(f"{suite}/{each.group}: {file} has tests of the package meta::relational::tests::query, which run on the simple data and the rows that "
                                f"its setUp adds: name the file in FILE_DATA (data_sets.py) and write the files again, or the rows are not Legend's")
            catalogue = _catalogue_of(file)
            name = each.expectation.name
            if name not in catalogue:
                problems.append(f"{suite}/{each.group}/{name}: no test of that name in {file}")
                continue
            found[id(each)] = (f"{file}::{name}", catalogue[name])
        ready = [e for e in members if id(e) in found]
        queries = []
        for each in ready:
            source, entries = found[id(each)]
            legend_sql = _legend_sql(entries)
            queries.append(next((e["sql"][0] for e in entries if e["assert"] == "assertEqualsH2Compatible" and _normal(e["sql"][1]) == _normal(legend_sql)), legend_sql))
        for each, sql, result in zip(ready, queries, h2.run([scripts[suite]], queries) if queries else []):
            source, entries = found[id(each)]
            name = each.expectation.name
            if not result["ok"]:
                problems.append(f"{suite}/{each.group}/{name}: H2 did not run it: {result['error'][:160]}")
                continue
            columns, kinds, rows = h2_rows.typed(result)
            try:
                check(source, canonical_rows([tuple(r) for r in rows]), len(columns))
            except AssertionError as error:
                claim = next((c for c in claims_of(source) if c["kind"] == "rows"), None)
                if claim is None:
                    problems.append(f"{suite}/{each.group}/{name}: H2's rows are not what Legend asserts: {str(error)[:200]}")
                    continue
                rows = _from_claim(claim, kinds)
            _write(each, source, _legend_sql(entries), columns, _types(kinds, rows), rows)
    for problem in problems:
        print("PROBLEM", problem)
    print(f"wrote the files of {len(new)} new specs, {len(problems)} problems")


def _in_query_package(file: str) -> bool:
    """Whether a test of the Pure file is in the package ``meta::relational::tests::query``, whose ``setUp`` adds rows to the simple data (see FILE_DATA)."""
    return any(t["qualified"].startswith("meta::relational::tests::query::") for t in extract_file(LEGEND_ROOT / file, LEGEND_ROOT))


def _catalogue_of(file: str) -> dict[str, list[dict]]:
    return {test["name"]: test["expected_sql"] for test in extract_file(LEGEND_ROOT / file, LEGEND_ROOT) if test["expected_sql"]}


def _document(each: Located, existing: dict | None) -> dict:
    expectation = each.expectation
    query = query_json.record(expectation.query)
    document: dict = {"name": expectation.name, "finder": each.spec.finder_name, "mapping": each.spec.mapping_file,
                      "query_text": query_json.render(query), "query": query}
    document.update({key: value for key, value in (existing or {}).items() if key not in GENERATED})
    return document


def _write(each: Located, source: str, legend_sql: str, columns: list[str], types: list[str], rows: list[list]) -> None:
    each.folder.mkdir(parents=True, exist_ok=True)
    document = _document(each, None)
    document.update({"result": f"{each.stem}.csv", "source": source, "legend_sql": f"{each.stem}.legend.sql"})
    each.path(".json").write_text(_json(document), encoding="utf-8")
    each.path(".csv").write_text(typed_csv.write(columns, types, rows), encoding="utf-8")
    each.path(".legend.sql").write_text(legend_sql.strip() + "\n", encoding="utf-8")


def write_json() -> None:
    for each in ported_specs():
        existing = json.loads(each.path(".json").read_text(encoding="utf-8")) if each.path(".json").is_file() else None
        each.path(".json").write_text(_json(_document(each, existing)), encoding="utf-8")


if __name__ == "__main__":
    what = sys.argv[1] if len(sys.argv) > 1 else "new"
    {"data": legend_data.main, "new": write_new, "json": write_json}[what]()
