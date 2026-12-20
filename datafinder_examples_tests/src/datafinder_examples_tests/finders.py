"""The finders that a mapping generates, imported as an engine's tests need them: the code is written to a folder of its own, imported under the names the
generator gives it, and taken out of ``sys.modules`` and ``sys.path`` again when the block ends, so that the next mapping's finders do not meet this one's."""
import contextlib
import importlib
import pathlib
import re
import shutil
import sys
import tempfile
from typing import Iterator

from datafinder_examples import example_path
from datafinder_generator.generator import generate
from mapping_markdown.markdown_mapping import load


def mapping_name(mapping_file: str) -> str:
    """The name of the mapping in the mapping file: what a ``MappingRuntime`` says it serves."""
    return load(str(example_path(mapping_file))).name


def _module_of(directory: pathlib.Path, class_name: str) -> str:
    """The dotted name of the generated module that defines the class."""
    found = [path for path in directory.rglob("*.py") if re.search(rf"^class {class_name}\b", path.read_text(), re.MULTILINE)]
    if len(found) != 1:
        raise LookupError(f"{class_name} is defined by {len(found)} generated modules, not one")
    return ".".join(found[0].relative_to(directory).with_suffix("").parts)


def _imported_from(directory: str) -> list[str]:
    """The modules in ``sys.modules`` that were imported from the directory (a package that has no file has the directory in its path)."""
    found = []
    for name, module in list(sys.modules.items()):
        places = [getattr(module, "__file__", None) or "", *map(str, getattr(module, "__path__", []) or [])]
        if any(place.startswith(directory) for place in places):
            found.append(name)
    return found


@contextlib.contextmanager
def generated_finders(mapping_file: str, class_names: list[str]) -> Iterator[dict[str, object]]:
    """The finders ``class_names`` of the mapping, by name: where each is generated is found in what is."""
    tmp = tempfile.mkdtemp()
    directory = pathlib.Path(tmp)
    generate(load(str(example_path(mapping_file))), tmp)
    modules = {name: _module_of(directory, name) for name in class_names}
    tops = {module.split(".")[0] for module in modules.values()}
    cleared = lambda: [name for name in sys.modules if any(name == top or name.startswith((top + "_", top + ".")) for top in tops)]  # noqa: E731
    for name in cleared():
        sys.modules.pop(name, None)
    sys.path.insert(0, tmp)
    try:
        yield {name: getattr(importlib.import_module(module), name)() for name, module in modules.items()}
    finally:
        if tmp in sys.path:
            sys.path.remove(tmp)
        for name in cleared():
            sys.modules.pop(name, None)
        for name in _imported_from(tmp):  # the finders that these import (a related one) are not in ``tops``, and the next mapping must not meet them
            sys.modules.pop(name, None)
        shutil.rmtree(tmp, ignore_errors=True)
