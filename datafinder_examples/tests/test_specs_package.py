"""The data-finder-specs project holds data only (and the script that generates the TPC-BiH data) and is released with the same version as data-finder, and so is
the project of each engine's SQL (data-finder-specs-sql-<engine>), which reads exactly that version of data-finder-specs."""
import tomllib
from pathlib import Path

from datafinder_examples import specs_root
from datafinder_examples_tests.spec_files import ENGINES

_ROOT = Path(__file__).resolve().parents[2]


def _version(pyproject: Path) -> str:
    return tomllib.loads(pyproject.read_text())["project"]["version"]


def test_the_specs_version_is_the_data_finder_version():
    assert _version(_ROOT / "datafinder_specs" / "pyproject.toml") == _version(_ROOT / "pyproject.toml")


def test_the_specs_project_has_no_python_but_the_script_that_generates_tpch_bih_data():
    python_files = [p.relative_to(specs_root()).as_posix() for p in specs_root().rglob("*.py") if "__pycache__" not in p.parts]
    assert python_files == ["specs/tpch_bih/generate_data.py"]


def test_there_is_a_project_of_the_sql_of_each_engine_and_no_other():
    projects = sorted(p.name for p in (_ROOT / "datafinder_specs_sql").iterdir() if p.is_dir())
    assert projects == sorted(ENGINES)


def test_the_sql_of_each_engine_is_released_with_the_data_finder_version_and_reads_exactly_that_version_of_the_specs():
    """Run ``uv run datafinder_examples/tools/bump_version.py <version>`` to set them all."""
    version = _version(_ROOT / "pyproject.toml")
    for engine in ENGINES:
        project = tomllib.loads((_ROOT / "datafinder_specs_sql" / engine / "pyproject.toml").read_text())["project"]
        assert project["name"] == f"data-finder-specs-sql-{engine}"
        assert project["version"] == version, engine
        assert project["dependencies"] == [f"data-finder-specs=={version}"], engine


def test_the_sql_projects_have_no_python():
    assert [p.as_posix() for p in (_ROOT / "datafinder_specs_sql").rglob("*.py") if "__pycache__" not in p.parts] == []
