"""Run Legend's SQL on H2, as Legend does: the dev-time tools that write the expected results of the ported tests use it.

``run(data_files, queries)`` starts one JVM with H2 (the version Legend uses, from the local Maven repository), runs the data scripts in an in-memory database,
then each query, with the time zone and locale that Legend runs its tests in (GMT; the US, where a week starts on Sunday, which ``DAY_OF_WEEK`` follows), and gives for each its columns, with the H2 type of each, and its rows, each cell as H2's text for it or None.
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import tempfile
from pathlib import Path

H2_VERSION = "2.1.214"
_JAR = Path(os.environ.get("H2_JAR", Path.home() / ".m2" / "repository" / "com" / "h2database" / "h2" / H2_VERSION / f"h2-{H2_VERSION}.jar"))
_SOURCE = Path(__file__).parent / "H2Run.java"


def _classes() -> Path:
    """The compiled helper, in a folder that is made once."""
    folder = Path(tempfile.gettempdir()) / "datafinder-legend-h2"
    folder.mkdir(exist_ok=True)
    compiled = folder / "H2Run.class"
    if not compiled.exists() or compiled.stat().st_mtime < _SOURCE.stat().st_mtime:
        subprocess.run(["javac", "-d", str(folder), str(_SOURCE)], check=True)
    return folder


_DATE = re.compile(r"'(\d{4})-(\d{1,2})-(\d{1,2})(?: (\d{1,2}):(\d{2}):(\d{2})(?:\.0+)?)?'")


def _padded(script: str) -> str:
    """The data script with each date literal written as H2 reads it: Legend's data has ``'2015-8-26 00:00:00'``, which H2 reads into a TIMESTAMP column and
    not into a DATE one, and ``'2015-8-15'``, which it reads in neither; the zero-padded date, with its time only when that is not midnight, is read by both."""
    def fix(m: re.Match) -> str:
        year, month, day, hour, minute, second = m.groups()
        text = f"{year}-{int(month):02d}-{int(day):02d}"
        if hour is not None and (int(hour), int(minute), int(second)) != (0, 0, 0):
            text += f" {int(hour):02d}:{minute}:{second}"
        return f"'{text}'"
    return _DATE.sub(fix, script)


def run(data_files: list[Path], queries: list[str]) -> list[dict]:
    """The result of each query: ``{"ok": True, "columns": [{"name", "type", "nullable"}], "rows": [[text or None]]}``, or ``{"ok": False, "error": ...}``."""
    if not _JAR.is_file():
        raise FileNotFoundError(f"H2 {H2_VERSION} is not at {_JAR}: set H2_JAR to the jar of the H2 that Legend uses")
    with tempfile.TemporaryDirectory() as tmp:
        scripts = []
        for i, data_file in enumerate(data_files):
            scripts.append(Path(tmp) / f"data{i}.sql")
            scripts[-1].write_text(_padded(Path(data_file).read_text(encoding="utf-8")), encoding="utf-8")
        queries_file = Path(tmp) / "queries.txt"
        queries_file.write_text("\n-----\n".join(queries) + "\n-----\n", encoding="utf-8")
        done = subprocess.run(["java", "-Duser.timezone=GMT", "-Duser.language=en", "-Duser.country=US", "-cp", f"{_JAR}{os.pathsep}{_classes()}", "H2Run", str(queries_file), *map(str, scripts)],
                              capture_output=True, text=True, encoding="utf-8")
    if done.returncode != 0:
        raise RuntimeError(f"H2 failed on {[str(f) for f in data_files]}:\n{done.stderr}")
    results = [json.loads(line) for line in done.stdout.splitlines() if line.strip()]
    if len(results) != len(queries):
        raise RuntimeError(f"H2 gave {len(results)} results for {len(queries)} queries")
    return results
