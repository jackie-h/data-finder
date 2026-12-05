"""Makes the tables of a suite in an Iceberg catalog, from the columns of its ``schema.sql`` (Iceberg has no DDL: its tables are made with schemas)."""
from __future__ import annotations

import re

from pyiceberg.catalog.memory import InMemoryCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import (BooleanType, DateType, DecimalType, DoubleType, FloatType, IcebergType, IntegerType, ListType, LongType, NestedField,
                             StringType, TimestampType)

from datafinder_examples_tests import engine_ddl, suite_data


def iceberg_type(type_: str, element_id: int = 1000) -> IcebergType:
    """The Iceberg type of a column type of ``schema.sql``."""
    kind = engine_ddl._kind(type_)
    if kind == "DECIMAL":
        precision, scale = re.findall(r"\d+", type_)
        return DecimalType(int(precision), int(scale))
    if kind == "VECTOR":
        return ListType(element_id, FloatType(), element_required=False)
    return {"INT": IntegerType(), "BIGINT": LongType(), "DOUBLE": DoubleType(), "DATE": DateType(), "TIMESTAMP": TimestampType(),
            "VARCHAR": StringType(), "BOOLEAN": BooleanType()}[kind]


def create_tables(catalog: InMemoryCatalog, suite: str) -> None:
    """Each namespace and table of the suite, with the columns of its ``schema.sql``: a primary key is an identifier field, and it and a NOT NULL are required."""
    for table in suite_data.tables(suite):
        namespace, _, name = table.name.rpartition(".")
        catalog.create_namespace_if_not_exists(namespace)
        columns = engine_ddl.split_columns(table.columns)
        required = set(table.primary_key) | set(table.not_null)
        fields = [NestedField(i + 1, column, iceberg_type(type_, 1000 + i), required=column in required) for i, (column, type_) in enumerate(columns)]
        keys = [field.field_id for field in fields if field.name in table.primary_key]
        catalog.create_table(f"{namespace}.{name}", schema=Schema(*fields, identifier_field_ids=keys))
