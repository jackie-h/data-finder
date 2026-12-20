"""Where the tables of a generated finder come from: the mapping and the data store, which decide the connection a query runs on.

A table is a relation of the model and knows nothing of mappings. The finder that is generated from a mapping does, and says so of each table it makes
(``from_mapping(mapping, store, Table(...))``). A table that no finder declared, such as one made by hand, comes from no mapping and has no store of its own (a
table in a schema has its store in ``schema.datastore``)."""
from __future__ import annotations

import threading
import weakref
from typing import TypeVar

from model.relational import Relation, Table, TableAlias, tables_read_by

T = TypeVar("T", bound=Table)

# the origin of each declared table, by the identity of the table: a table is not hashed by what it holds, and a table that goes is forgotten
_ORIGINS: dict[int, tuple[str, str]] = {}
_LOCK = threading.Lock()


def from_mapping(mapping: str, store: str, table: T) -> T:
    """Say that the table is in the data store of the mapping, and give it back."""
    key = id(table)
    with _LOCK:
        _ORIGINS[key] = (mapping, store)
    weakref.finalize(table, _forget, key)
    return table


def _forget(key: int) -> None:
    with _LOCK:
        _ORIGINS.pop(key, None)


def _tables(relation: Relation | None) -> list[Table]:
    if isinstance(relation, Table):
        return [relation]
    if isinstance(relation, TableAlias):
        return [relation.relation] if isinstance(relation.relation, Table) else tables_read_by(relation)
    return []


def stores_of(relation: Relation | None) -> list[str]:
    """The names of the data stores a relation reads, in the order they are first met: a table's own, the store of what a table alias is an alias of, and
    the stores of the tables a query reads. A table that has no store (one made by hand, outside a mapping) names none."""
    found: list[str] = []
    for table in _tables(relation):
        origin = _ORIGINS.get(id(table))
        name = origin[1] if origin is not None else (
            table.schema.datastore.name if table.schema is not None and table.schema.datastore is not None else None)
        if name is not None and name not in found:
            found.append(name)
    return found


def mapping_of(relation: Relation | None) -> str | None:
    """The name of the mapping a table, or the first table of a query, was generated from; none for a table made by hand."""
    for table in _tables(relation):
        origin = _ORIGINS.get(id(table))
        if origin is not None:
            return origin[0]
    return None
