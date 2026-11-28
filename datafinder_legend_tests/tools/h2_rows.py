"""The rows of an H2 result as the values of the typed CSV (``typed_csv``): H2 gives each cell as text, and the type of its column says what it is."""
from __future__ import annotations

import datetime
import decimal
from typing import Any

_INTEGER = {"INTEGER", "BIGINT", "SMALLINT", "TINYINT", "INT", "INT4", "INT8"}
_DOUBLE = {"DOUBLE PRECISION", "DOUBLE", "REAL", "FLOAT", "FLOAT4", "FLOAT8"}
_DECIMAL = {"NUMERIC", "DECIMAL", "DECFLOAT"}
_STRING = {"CHARACTER VARYING", "CHARACTER", "CHAR", "VARCHAR", "CLOB", "CHARACTER LARGE OBJECT", "VARCHAR_IGNORECASE"}


def model_type(h2_type: str) -> str:
    """The name in the model (``typed_csv``) of an H2 column type."""
    name = h2_type.upper()
    if name in _INTEGER:
        return "Integer"
    if name in _DOUBLE:
        return "Double"
    if name in _DECIMAL:
        return "Decimal"
    if name in _STRING or name == "NULL":
        return "String"
    if name == "BOOLEAN":
        return "Boolean"
    if name == "DATE":
        return "Date"
    if name.startswith("TIMESTAMP"):
        return "DateTime"
    raise ValueError(f"H2 type {h2_type} has no model type yet")


def value(text: str | None, kind: str) -> Any:
    """The value of a cell of H2's text, of the model type ``kind``."""
    if text is None:
        return None
    if kind == "Integer":
        return int(text)
    if kind == "Double":
        return float(text)
    if kind == "Decimal":
        return decimal.Decimal(text)
    if kind == "Boolean":
        return text.upper() == "TRUE"
    if kind == "Date":
        return datetime.date.fromisoformat(text)
    if kind == "DateTime":
        return datetime.datetime.fromisoformat(text)
    return text


def typed(result: dict) -> tuple[list[str], list[str], list[list[Any]]]:
    """The names of the columns of an H2 result, their model types, and the rows."""
    kinds = [model_type(c["type"]) for c in result["columns"]]
    rows = [[value(cell, kind) for cell, kind in zip(row, kinds)] for row in result["rows"]]
    return [c["name"] for c in result["columns"]], kinds, rows
