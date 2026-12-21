"""Sets the version of data-finder in each place it is written: ``uv run datafinder_examples/tools/bump_version.py 0.1.25``
(or a snapshot, ``0.1.26.dev7``, which the snapshot workflow builds and publishes from main without committing it).

It is the version of data-finder (pyproject.toml), of data-finder-specs (datafinder_specs/pyproject.toml), and of the project of the SQL of each engine
(datafinder_specs_sql/<engine>/pyproject.toml, which also reads exactly that version of data-finder-specs). It then runs ``uv lock``, which writes the
version into uv.lock. A test fails when they differ.
"""
import re
import subprocess
import sys
from pathlib import Path

root = Path(__file__).resolve().parent.parent.parent


def bump(path: Path, version: str) -> None:
    text = path.read_text(encoding="utf-8")
    text = re.sub(r'^version = "[^"]*"', f'version = "{version}"', text, count=1, flags=re.MULTILINE)
    text = re.sub(r'"data-finder-specs==[^"]*"', f'"data-finder-specs=={version}"', text)
    path.write_text(text, encoding="utf-8")


if __name__ == "__main__":
    if len(sys.argv) != 2 or not re.fullmatch(r"\d+\.\d+\.\d+(\.dev\d+)?", sys.argv[1]):
        sys.exit("usage: bump_version.py MAJOR.MINOR.PATCH[.devN]")
    projects = [root / "pyproject.toml", root / "datafinder_specs" / "pyproject.toml", *sorted((root / "datafinder_specs_sql").glob("*/pyproject.toml"))]
    for project in projects:
        bump(project, sys.argv[1])
        print(f"set {project.relative_to(root)}")
    subprocess.run(["uv", "lock"], cwd=root, check=True)
