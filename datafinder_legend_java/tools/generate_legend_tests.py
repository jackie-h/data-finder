"""Writes the Legend version of the specs of datafinder_specs: a Pure model, database, mapping and runtime for each suite, and a JUnit class for each group of specs.

``uv run datafinder_legend_java/tools/generate_legend_tests.py [suite ...]`` writes ``datafinder_legend_java/src/test/{java/generated,resources/<suite>}``;
``cd datafinder_legend_java && mvn test`` then runs the queries in Legend on PostgreSQL in a container (``datafinder.LegendHarness``) and compares what Legend
gives with the CSV of the spec. Nothing generated is edited by hand.

A spec is translated from its JSON, the recorded calls of the finder API (``query_json.py``), so the translation is the one for every language. A query
that has no Pure spelling yet is written as a test that is ignored with the reason, which the report at the end counts: it is the list of what is left to
translate, not something that passes.
"""
from __future__ import annotations

import dataclasses
import json
import re
import shutil
import subprocess
import tempfile
import sys
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SPECS = ROOT / "datafinder_specs" / "specs"
POSTGRES_SQL = ROOT / "datafinder_specs_sql" / "postgres" / "specs"
DUCKDB_SQL = ROOT / "datafinder_specs_sql" / "duckdb" / "specs"
OUT = ROOT / "datafinder_legend_java" / "src" / "test"
MODELS = SPECS / "models"
SUITES = ["companies", "companies_missing_category", "companies_scalar", "diamond", "people_denormalised", "join_conditions", "orgchart_inheritance", "places", "sql_query_sets",
          "finance", "finance_group_by", "finance_numeric", "orgchart", "embedded", "bitemporal_dates", "bitemporal_infinity", "business_range", "business_range_infinity",
          "null_end_milestoning", "processing_snapshot", "schema_milestoning", "table_milestoning", "joins_through_tables", "milestoned_union", "sql_queries", "tpch_bih"]  # the suites translated so far


class Unsupported(Exception):
    """The query, or the model, has no Pure spelling yet (the reason is the message)."""


# --- the model and the mapping, read from their markdown -------------------------------------------------------------------------------------

@dataclass
class Prop:
    display: str  # the name of the column a query gives for it: "Id"
    id: str       # "id"
    type: str
    multiplicity: str
    target: str | None = None  # the class that a property of an association has


@dataclass
class Column:
    name: str
    type: str
    key: bool
    nullable: bool
    prop: str
    literal: str | None = None  # a column of a set's query that is a constant (``'agency1' AS source``): the mapping gives the property this value


@dataclass
class ClassDef:
    extends: list[str]
    props: list[Prop]


@dataclass
class AssocDef:
    name: str
    source: str
    source_prop: Prop  # on the source class, of the target class
    target: str
    target_prop: Prop | None  # on the target class, of the source class


@dataclass
class Model:
    classes: dict[str, ClassDef] = field(default_factory=dict)
    associations: list[AssocDef] = field(default_factory=list)

    def merge(self, other: "Model") -> None:
        self.classes.update(other.classes)
        self.associations += other.associations

    def own(self, name: str) -> list[Prop]:
        """The properties of a class and of the classes it extends, the ones of a class that is extended first."""
        found: list[Prop] = []
        for parent in self.classes[name].extends:
            found += [p for p in self.own(parent) if p.id not in {q.id for q in found}]
        return found + [p for p in self.classes[name].props if p.id not in {q.id for q in found}]

    def navigations(self, name: str) -> list[Prop]:
        """The properties that the associations give a class, and the classes it extends."""
        found = [p for parent in self.classes[name].extends for p in self.navigations(parent)]
        for a in self.associations:
            if a.source == name:
                found.append(a.source_prop)
            if a.target == name and a.target_prop is not None:
                found.append(a.target_prop)
        return found

    def ancestors(self, name: str) -> list[str]:
        return [name, *(c for parent in self.classes[name].extends for c in self.ancestors(parent))]


def _rows(lines: list[str], start: int) -> tuple[list[list[str]], int]:
    """The rows of the markdown table at ``start`` (its header and rule skipped), and the line after it."""
    rows, i = [], start + 2
    while i < len(lines) and lines[i].lstrip().startswith("|"):
        rows.append([c.strip() for c in lines[i].strip().strip("|").split("|")])
        i += 1
    return rows, i


def read_model(path: Path) -> Model:
    model, lines, name = Model(), path.read_text(encoding="utf-8").splitlines(), None
    i = 0
    while i < len(lines):
        line = lines[i]
        if line.startswith("### Class:"):
            head = line.split(":", 1)[1].strip()
            name, _, parents = head.partition(" extends ")
            name = name.strip()
            model.classes[name] = ClassDef([p.strip() for p in parents.split(",")] if parents else [], [])
        elif line.startswith("| Property") and name:
            rows, i = _rows(lines, i)
            model.classes[name].props = [Prop(r[0], r[1], r[2], r[3]) for r in rows]
            continue
        elif line.startswith("### Association:"):
            j = i + 1
            while not lines[j].startswith("|"):
                j += 1
            rows, i = _rows(lines, j)
            r = rows[0]  # Name, Source, Source Property Name, Source Property ID, Source Multiplicity, Target, Target Property Name, Target Property ID, Target Multiplicity
            target_prop = Prop(r[6], r[7], r[1], r[8], target=r[1]) if r[7] else None
            model.associations.append(AssocDef(r[0], r[1], Prop(r[2], r[3], r[5], r[4], target=r[5]), r[5], target_prop))
            continue
        i += 1
    return model


@dataclass
class Table:
    schema: str
    name: str
    class_name: str | None  # None for a table that only joins others
    columns: list[Column]
    milestoning: str | None
    scheme: dict[str, str] = field(default_factory=dict)  # the columns of the milestoning scheme of the table, by what they are (``processing_start``...)
    set_id: str | None = None  # a set of a class that is the union of several: the query that makes it reads this table, and the set has this id
    unsupported: str | None = None  # why the query of a set is more than a table's columns


@dataclass
class Join:
    """One hop of an association: the table it starts from, the columns that are equal, and a condition besides them."""
    name: str  # the association
    hop: int
    schema: str
    source_table: str
    source_column: str
    target_table: str
    target_column: str
    condition: str = ""
    set_id: str | None = None  # the set of the class that the association starts from

    @property
    def join_name(self) -> str:
        clean = re.sub(r"\W+", "_", self.name).strip("_")
        return f"{clean}_{self.set_id}_{self.hop}" if self.set_id else f"{clean}_{self.hop}"


@dataclass
class Mapping:
    name: str
    models: list[Path]
    tables: list[Table]
    joins: list[Join]
    queries: bool = False  # a class mapped to a query that is not one of the sets of a union
    embedded_joins: bool = False  # an association of a property that is embedded in a class
    sets: list[Table] = field(default_factory=list)  # the sets of the classes that are the union of several queries


def read_mapping(path: Path) -> Mapping:
    lines, models, tables, joins, schema = path.read_text(encoding="utf-8").splitlines(), [], [], [], "main"
    sets: list[Table] = []
    set_aliases: dict[str, dict[str, str]] = {}
    schemes: dict[str, dict[str, str]] = {}
    name = lines[0].lstrip("# ").strip()
    i = 0
    while i < len(lines):
        line = lines[i]
        if line.startswith("## Model:"):
            models.append((path.parent / line.split(":", 1)[1].strip()).resolve())
        elif line.startswith("## DataStore:"):
            schemes = {}
        elif line.startswith("| Scheme"):
            header = [c.strip() for c in line.strip().strip("|").split("|")]
            rows, i = _rows(lines, i)
            for r in rows:
                schemes[r[0]] = {h: v for h, v in zip(header[1:], r[1:]) if v}
            continue
        elif line.startswith("### Schema:"):
            schema = line.split(":", 1)[1].strip()
        elif line.startswith("#### Query:"):
            head = re.match(r"#### Query:\s*(\w+)\s*(?:→|->)\s*(\w+)\s*(?:\(set:\s*(\w+)\))?", line)
            if head is None or head.group(3) is None:
                i += 1
                continue  # a query that is not one of the sets of a union
            sql, j = "", i + 1
            if lines[i + 2].startswith("```"):
                end = i + 3
                while not lines[end].startswith("```"):
                    end += 1
                sql = " ".join(x.strip() for x in lines[i + 3:end])
            j = i + 1
            while not lines[j].startswith("|"):
                j += 1
            rows, i = _rows(lines, j)
            found = re.fullmatch(r"SELECT\s+(.*?)\s+FROM\s+(\w+)", sql, re.I)
            alias, literals, reason = {}, {}, None
            if found is None:
                reason = f"a query that is more than the columns of a table: {sql}"
            else:
                for item in re.findall(r"(?:'[^']*'|[^,'])+", found.group(1)):
                    one = re.fullmatch(r"\s*(\w+)(?:\s+AS\s+(\w+))?\s*", item, re.I)
                    constant = re.fullmatch(r"\s*('[^']*')\s+AS\s+(\w+)\s*", item, re.I)
                    if constant:
                        literals[constant.group(2)] = constant.group(1)
                        continue
                    if one is None:
                        reason = f"a query with the expression {item.strip()}"
                        break
                    alias[one.group(2) or one.group(1)] = one.group(1)
            table = found.group(2) if found else head.group(1)
            sets.append(Table(schema, table, head.group(2), [Column(alias.get(r[0], r[0]), r[1], r[2] == "PK", r[3] != "N", r[4], literals.get(r[0])) for r in rows],
                              head.group(4) if False else None, {}, head.group(3), reason))
            set_aliases[head.group(3)] = alias
            continue
        elif line.startswith("#### Association:"):
            j = i + 1
            while not lines[j].startswith("|"):
                j += 1
            rows, i = _rows(lines, j)
            named = re.match(r"#### Association:\s*(\w+)\s*(?:\(source set:\s*(\w+)\))?", line)
            assert named, line
            set_id = named.group(2)
            chosen = next((t for t in sets if t.set_id == set_id), None) if set_id else None
            source = chosen.name if chosen else tables[-1].name
            for hop, r in enumerate(rows, 1):  # each row is a hop, from the table the one before reached
                first = set_aliases.get(set_id or "", {}).get(r[0], r[0]) if hop == 1 else r[0]
                joins.append(Join(named.group(1) if set_id else line.split(":", 1)[1].strip(), hop, schema, source, first, r[1], r[2], r[3] if len(r) > 3 else "", set_id))
                source = r[1]
            continue
        elif line.startswith("#### Table:"):
            head = re.match(r"#### Table:\s*(\w+)\s*(?:(?:→|->)\s*(\w+))?\s*(?:\(milestoning:\s*(\w+)\))?", line)
            assert head, line
            j = i + 1
            while not lines[j].startswith("|"):
                j += 1
            rows, i = _rows(lines, j)
            tables.append(Table(schema, head.group(1), head.group(2), [Column(r[0], r[1], r[2] == "PK", r[3] != "N", r[4]) for r in rows], head.group(3), schemes.get(head.group(3) or "", {})))
            continue
        i += 1
    return Mapping(name, models, tables, joins, any(line.startswith("#### Query:") and "(set:" not in line for line in lines),
                   any(line.startswith("#### Association:") and "(embedded in" in line for line in lines), sets=sets)


_PURE_TYPES = {"Integer": "Integer", "String": "String", "Double": "Float", "Float": "Float", "Decimal": "Decimal", "Boolean": "Boolean",
               "Date": "StrictDate", "DateTime": "DateTime"}


_COLUMN_TYPES = {"INT": "Integer", "VARCHAR": "String", "DOUBLE": "Double", "DATE": "Date", "TIMESTAMP": "DateTime", "BOOLEAN": "Boolean"}


def _db_type(text: str) -> str:
    plain = {"INT": "INTEGER", "VARCHAR": "VARCHAR(200)", "DOUBLE": "DOUBLE", "DATE": "DATE", "TIMESTAMP": "TIMESTAMP", "BOOLEAN": "BIT", "BIGINT": "BIGINT"}
    if text in plain:
        return plain[text]
    if re.fullmatch(r"(DECIMAL|NUMERIC)\(\d+,\s*\d+\)", text) or re.fullmatch(r"VARCHAR\(\d+\)", text):
        return text.replace(" ", "")
    raise Unsupported(f"the column type {text}")


def _q(name: str) -> str:
    """A column name as the schema spells it: quoted when it has capitals, as the DDL of the suites quotes it. (``DATE`` is a word of Pure's grammar that
    a quoted name cannot be looked up by in a milestoning, so it is written as it is.)"""
    return name if name == name.lower() or name == "DATE" else f'"{name}"'


def _ms(name: str) -> str:
    """A column name in a milestoning: Pure takes the name there as it is, and finds the column of that name."""
    return name


def _mult(multiplicity: str) -> str:
    return "[1]" if multiplicity == "1" else f"[{multiplicity}]"


def pure_text(mapping: Mapping, root: str) -> tuple[str, dict[str, Prop], str, dict[str, dict[str, Prop]]]:
    """The Pure of the suite's model, database, mapping and runtime, the properties of the class that a finder reads (a navigation is a property with
    a target), its Pure name, and the properties of each class."""
    if mapping.embedded_joins:
        raise Unsupported("the mapping joins the tables of a property that is embedded in a class")
    if mapping.queries:
        raise Unsupported("the mapping reads a class from a query that is not one of the sets of a union")
    for one in mapping.sets:
        if one.unsupported:
            raise Unsupported(one.unsupported)
    known = {t.name for t in mapping.tables}
    for j in mapping.joins:
        if j.target_table not in known:
            raise Unsupported(f"the mapping joins to the set of a query ({j.target_table}), not to a table")
    model = Model()
    for path in mapping.models:
        model.merge(read_model(path))
    # the classes that are mapped, the ones they extend, and the ones that an embedded property reads
    needed: list[str] = []

    def need(name: str) -> None:
        for c in model.ancestors(name):
            if c not in needed:
                needed.append(c)

    mapped_tables = [t for t in mapping.tables if t.class_name] + mapping.sets
    for t in mapped_tables:
        need(t.class_name)
    navigations = {c: {p.id: p for p in model.navigations(c)} for c in model.classes}
    for t in mapped_tables:
        for column in t.columns:
            klass = t.class_name
            for step in column.prop.split(".")[:-1]:
                klass = navigations[klass][step].target
                need(klass)
    associations = [a for a in model.associations if a.source in needed and a.target in needed]
    scalar = {c: [p for p in model.own(c) if p.type in _PURE_TYPES] for c in needed}  # a Vector has no Pure type: it is left out
    extra: dict[str, list[Prop]] = {}  # a column that the mapping gives a property the model does not have (``validFrom``, ``businessDate``) is one of its own
    for t in mapped_tables:
        known = {p.id for p in model.own(t.class_name)} | {p.id for p in navigations[t.class_name].values()}
        for column in t.columns:
            if column.prop and "." not in column.prop and column.prop not in known and column.type in _COLUMN_TYPES:
                display = re.sub(r"(?<=[a-z])(?=[A-Z])", " ", column.prop).title()
                prop = Prop(display, column.prop, _COLUMN_TYPES[column.type], "0..1" if column.nullable else "1")
                extra.setdefault(t.class_name, []).append(prop)
                scalar[t.class_name].append(prop)
    out = ["###Pure"]
    temporal = {t.class_name: _temporal_kind(t) for t in mapped_tables if t.milestoning}
    one_way = [a for a in associations if a.target_prop is None]  # a property of its class, not an association: Pure's association has two properties
    for c in needed:
        extends = f" extends {', '.join('spec::' + p for p in model.classes[c].extends)}" if model.classes[c].extends else ""
        own = [p for p in model.classes[c].props if p.type in _PURE_TYPES] + extra.get(c, [])
        stereotype = f"<<temporal.{temporal[c][1]}temporal>> " if c in temporal else ""
        out += [f"Class {stereotype}spec::{c}{extends}", "{", *(f"  {p.id}: {_PURE_TYPES[p.type]}{_mult(p.multiplicity)};" for p in own),
                *(f"  {a.source_prop.id}: spec::{a.target}{_mult(a.source_prop.multiplicity)};" for a in one_way if a.source == c), "}", ""]
    for a in associations:
        if a in one_way:
            continue
        out += [f"Association spec::{a.name}", "{", f"  {a.source_prop.id}: spec::{a.target}{_mult(a.source_prop.multiplicity)};"]
        if a.target_prop is not None:
            out.append(f"  {a.target_prop.id}: spec::{a.source}{_mult(a.target_prop.multiplicity)};")
        out += ["}", ""]
    out += ["###Relational", "Database spec::DB", "("]
    schemas: dict[str, list[Table]] = {}
    for t in mapping.tables:
        schemas.setdefault(t.schema, []).append(t)
    for schema, tables in schemas.items():
        out += [f"  Schema {schema}", "  ("]
        for t in tables:
            out += [f"    Table {t.name}", "    ("]
            columns = [c for c in t.columns if not c.type.startswith("VECTOR")]
            # Pure wants a primary key on a milestoned table: a table with none in its mapping takes the columns that its properties read as one
            keyed = {c.name for c in columns if c.key} or ({c.name for c in columns if c.prop and c.prop not in ("validFrom", "validTo")} if t.milestoning else set())
            if t.milestoning:
                out.append(f"      {_milestoning_text(t)}")
            out.append(",\n".join(f"      {_q(c.name)} {_db_type(c.type)}{' PRIMARY KEY' if c.name in keyed else ''}" for c in columns))
            out += ["    )"]
        out += ["  )"]
    for j in mapping.joins:
        out.append(f"  Join {j.join_name}({_join_text(mapping, j)})")
    out += [")", "", "###Mapping", "Mapping spec::Mapping", "("]
    for t in mapped_tables:
        by_prop = {c.prop: c for c in t.columns}
        mapped = [p for p in scalar[t.class_name] if p.id in by_prop]
        embedded = [c for c in t.columns if "." in c.prop]
        out += [f"  spec::{t.class_name}{'[' + t.set_id + ']' if t.set_id else ''}: Relational", "  {"]
        lines = [f"    {p.id}: {by_prop[p.id].literal or f'[spec::DB]{t.schema}.{t.name}.{_q(by_prop[p.id].name)}'}" for p in mapped]
        lines += [f"    {a.source_prop.id}: [spec::DB]{_hops(mapping, a.name, t.set_id)}" for a in one_way if a.source in model.ancestors(t.class_name) and _hops(mapping, a.name, t.set_id)]
        for first in dict.fromkeys(c.prop.split(".")[0] for c in embedded):
            lines.append(_embedded(first, [c for c in embedded if c.prop.split(".")[0] == first], 0, t, "    "))
        out += [",\n".join(lines), "  }"]
    for klass in dict.fromkeys(t.class_name for t in mapping.sets):
        ids = ", ".join(t.set_id for t in mapping.sets if t.class_name == klass)
        out += [f"  *spec::{klass}: Operation", "  {", f"    meta::pure::router::operations::union_OperationSetImplementation_1__SetImplementation_MANY_({ids})", "  }"]
    for a in associations:
        if a in one_way:
            continue
        names = [a.source_prop.id] + ([a.target_prop.id] if a.target_prop is not None else [])
        if not any(j.name == a.name for j in mapping.joins):
            continue  # nothing joins the tables: the properties are read from the row (embedded)
        out += [f"  spec::{a.name}: Relational", "  {", "    AssociationMapping", "    (",
                ",\n".join(f"      {n}: [spec::DB]{_hops(mapping, a.name)}" for n in names), "    )", "  }"]
    out += [")", "", "###Runtime", "Runtime spec::Runtime", "{", "  mappings: [ spec::Mapping ];", "  connections:", "  [", "    spec::DB:", "    [",
            "      c1: #{", "        RelationalDatabaseConnection", "        {", "          ${CONNECTION}",
            "        }", "      }#", "    ]", "  ];", "}", ""]
    classes = {c: {p.id: p for p in [*scalar[c], *navigations[c].values()]} for c in needed}
    return "\n".join(out), classes[root], root, classes, temporal.get(root, ("", ""))[1]


def _join_text(mapping: Mapping, j: Join) -> str:
    """The Pure of a join: its equal columns, and its condition (SQL's ``AND``, ``OR`` and ``IS NULL`` are written as Pure writes them, and a column of a
    table is named with its schema)."""
    target = "{target}" if j.target_table == j.source_table else f"{_schema_of(mapping, j.target_table)}.{j.target_table}"  # a table joined to itself
    text = f"{j.schema}.{j.source_table}.{_q(j.source_column)} = {target}.{_q(j.target_column)}"
    if j.condition:
        tables = {t.name: t.schema for t in mapping.tables}
        condition = re.sub(r"\b(\w+)\.(\w+)\b", lambda m: f"{tables[m.group(1)]}.{m.group(1)}.{_q(m.group(2))}" if m.group(1) in tables else f"{m.group(1)}.{_q(m.group(2))}", j.condition)
        condition = re.sub(r"\bIS NOT NULL\b", "is not null", condition, flags=re.I)
        condition = re.sub(r"\bIS NULL\b", "is null", condition, flags=re.I)
        condition = re.sub(r"\bAND\b", "and", condition)
        condition = re.sub(r"\bOR\b", "or", condition)
        text += f" and {condition}"
    return text


def _hops(mapping: Mapping, name: str, set_id: str | None = None) -> str:
    """The joins of an association, for the set that it starts from: those the association names for the set, or all of its joins when it names none."""
    named = [j for j in mapping.joins if j.name == name and j.set_id == set_id]
    return " > ".join(f"@{j.join_name}" for j in named) if named or set_id is None else _hops(mapping, name) if not any(j.name == name and j.set_id for j in mapping.joins) else ""


def _temporal_kind(t: Table) -> tuple[str, str]:
    """Which axes the table is milestoned on: ``processing``, ``business`` or ``bitemporal`` (the stereotype of its class)."""
    s = t.scheme
    processing = bool(s.get("processing_start") or s.get("processing_datetime"))
    business = bool(s.get("business_date") or s.get("business_date_from"))
    return t.milestoning or "", "bi" if processing and business else "processing" if processing else "business"


def _infinity(text: str | None, default: str) -> str:
    return "%" + (text or default).strip().replace(" ", "T")


def _milestoning_text(t: Table) -> str:
    s, parts = t.scheme, []
    if s.get("processing_start"):
        parts.append(f"processing(PROCESSING_IN={_ms(s['processing_start'])}, PROCESSING_OUT={_ms(s['processing_end'])}, OUT_IS_INCLUSIVE=false, "
                     f"INFINITY_DATE={_infinity(s.get('processing_infinite_datetime') or s.get('infinite_datetime'), '9999-12-31T23:59:59')})")
    elif s.get("processing_datetime"):
        parts.append(f"processing(PROCESSING_SNAPSHOT_DATE={_ms(s['processing_datetime'])})")
    if s.get("business_date_from"):
        parts.append(f"business(BUS_FROM={_ms(s['business_date_from'])}, BUS_THRU={_ms(s['business_date_to'])}, THRU_IS_INCLUSIVE=false, "
                     f"INFINITY_DATE={_infinity(s.get('business_infinite_datetime') or s.get('infinite_datetime'), '9999-12-31')})")
    elif s.get("business_date"):
        parts.append(f"business(BUS_SNAPSHOT_DATE={_ms(s['business_date'])})")
    return f"milestoning({', '.join(parts)})"


def _schema_of(mapping: Mapping, table: str) -> str:
    return next(t.schema for t in mapping.tables if t.name == table)


def _embedded(prop: str, columns: list[Column], depth: int, table: Table, indent: str) -> str:
    """The mapping of a property that has no table of its own: ``firm ( legalName: [DB]t.c, address ( name: [DB]t.c ) )``."""
    inner = []
    for leaf in [c for c in columns if len(c.prop.split(".")) == depth + 2]:
        inner.append(f"{indent}  {leaf.prop.split('.')[-1]}: {leaf.literal or f'[spec::DB]{table.schema}.{table.name}.{_q(leaf.name)}'}")
    for nxt in dict.fromkeys(c.prop.split(".")[depth + 1] for c in columns if len(c.prop.split(".")) > depth + 2):
        inner.append(_embedded(nxt, [c for c in columns if len(c.prop.split(".")) > depth + 2 and c.prop.split(".")[depth + 1] == nxt], depth + 1, table, indent + "  "))
    return f"{indent}{prop}\n{indent}(\n" + ",\n".join(inner) + f"\n{indent})"


# --- a query, from its JSON to Pure ---------------------------------------------------------------------------------------------------------

@dataclass
class Col:
    """A column the query gives: its name, and the Pure expression of a row ``$x`` that it is."""
    name: str
    expr: str
    kind: str = "value"  # "value", or "condition" for what is true or false
    prop: str | None = None  # the id of the property, when the column is a plain property
    window: "Window | None" = None
    order: list = field(default_factory=list)  # what the values of an aggregate are put in the order of (the joined text)
    diff: tuple[str, str] | None = None  # the two sides of a subtraction, which is a difference of dates when it is compared with an interval
    many: bool = False  # a column of the rows that a to-many navigation reaches
    of: "Rel | None" = None  # the result that a column is read from by name
    agg: str | None = None  # the Pure function that reduces the values of the column, when it is an aggregate of the rows of a group
    reducer: str | None = None  # the whole reduce of an aggregate that has a function or a comparison of aggregates in it: ``$y->count() == $y->count()``
    label: str | None = None  # what a function of it is named after, when that is not its name (a constant's text)


class Finder:
    pass


@dataclass
class Nav:
    """A navigation of the query (``f.firm().address()``): the class it has reached, the names of the properties it has gone through, and its Pure."""
    cls: str
    path: list[str]
    expr: str
    many: bool = False  # whether a step of it has many rows (the aggregates of such a column are per row of the query, over the rows it reaches)
    plain: bool = True  # whether it is only properties of the row (no filter), which a sort or a group can name by their ids
    ids: str = ""


@dataclass
class Literal:
    """A typed literal of the query (a date, a datetime, a decimal), as Pure writes it."""
    kind: str
    value: str

    def pure(self) -> str:
        if self.kind == "float":
            # Pure has no literal for them: Java's spelling, parsed
            java = {"nan": "NaN", "inf": "Infinity", "+inf": "Infinity", "-inf": "-Infinity"}.get(self.value.lower())
            if java is None:
                raise Unsupported(f"the float {self.value}")
            return f"('{java}'->parseFloat())" if java.startswith("-") else f"'{java}'->parseFloat()"
        if self.kind == "raw":
            return self.value
        if self.kind == "decimal":
            return f"({self.value}D)" if self.value.startswith("-") else f"{self.value}D"
        return f"%{self.value}"


@dataclass
class Interval:
    """A number of microseconds, added to or taken from a date and time."""
    microseconds: int


@dataclass
class Window:
    """A column that a function gives for each row, over a window of the rows: the Pure of its function (``$p->rank($w,$r)``, or the aggregate over the
    values of its operand), the operand, and what the window is partitioned and ordered by."""
    function: str
    operand: "Col"
    aggregate: str | None = None
    partition: list["Col"] = field(default_factory=list)
    order: list["Sorted"] = field(default_factory=list)


@dataclass
class Param:
    """A parameter of a lambda in the query: ``r`` of ``lambda r: ...``."""
    name: str


@dataclass
class Lam:
    params: list[str]
    body: object  # the node of the body, or a plain value


@dataclass
class Agg:
    """An aggregate of a column of a row: the Pure that maps a row to the value, and the function of the values."""
    var: str
    mapped: str
    fn: str
    text: str | None = None  # the reduce, when it is more than the function (``$y->sum() / 5.0``)


@dataclass
class Grouped:
    rel: "Rel"
    keys: list[str]


@dataclass
class When:
    """``when(c).then(v).when(c2).then(v2)...``: the branches so far (a condition and its value), and the condition waiting for its value."""
    branches: list[tuple[str, object]] = field(default_factory=list)
    pending: str | None = None


@dataclass
class Rel:
    """A relation: the Pure that makes it, and the names of its columns."""
    pure: str
    columns: list[str]
    ordered: bool = False
    props: list[str | None] = field(default_factory=list)  # the id of the property each column is, or None
    grouped: bool = False  # the rows are groups: the columns are the keys and the aggregates
    sources: list[tuple[str, str | None]] = field(default_factory=list)  # (expression, aggregate) of each column, to find a sort key among them


@dataclass
class Sorted:
    expr: "Col"
    descending: bool


def _snake(text: str) -> str:
    return re.sub(r"(?<!^)(?=[A-Z])", "_", text).lower()


def _canonical(name: str) -> str:
    return name.rstrip("_").replace("_", "").lower()


def _literal(value) -> str:
    if isinstance(value, Literal):
        return value.pure()
    if value is None:
        return "[]"  # a missing value is an empty collection in Pure
    if isinstance(value, list):
        return "[" + ", ".join(_literal(v) for v in value) + "]"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        text = str(value) if isinstance(value, int) else repr(value)
        return f"({text})" if text.startswith("-") else text  # -1.2->ceiling() is -(1.2->ceiling())
    if isinstance(value, str):
        return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"
    raise Unsupported(f"the literal {value!r}")


_COMPARE = {">": ">", ">=": ">=", "<": "<", "<=": "<=", "==": "==", "!=": "!="}
_ARITHMETIC = {"+": "+", "-": "-", "*": "*", "/": "/"}
_STRING_FUNCTIONS = {"upper": "toUpper", "lower": "toLower", "length": "length", "trim": "trim"}
_AGGREGATES = {"count": "count", "sum": "sum", "min": "min", "max": "max", "average": "average"}
_JOINS = {"inner": "INNER", "left": "LEFT", "right": "RIGHT", "outer": "FULL", "full": "FULL", "cross": "CROSS"}
_WINDOWS = {"rank", "first", "last", "shift", "qcut"}
_STATISTICS = {"std": "stdDev", "var": "variance"}
_FINDER_AGGREGATES = {"count_distinct": "distinct()->count()", "count": "count", "sum": "sum", "min": "min", "max": "max", "average": "average"}
# column functions that are a call of a Pure function: name -> (Pure function, number of arguments, kind of the result)
_CALLS = {"abs": ("abs", 0, "value"), "sqrt": ("sqrt", 0, "value"), "quarter": ("quarter", 0, "value"), "reverse": ("reverseString", 0, "value"), "ceil": ("ceiling", 0, "value"), "floor": ("floor", 0, "value"), "round": ("round", 1, "value"), "sin": ("sin", 0, "value"),
          "power": ("pow", 1, "value"), "strip": ("trim", 0, "value"), "replace": ("replace", 2, "value"), "matches": ("matches", 1, "condition"),
          "year": ("year", 0, "value"), "month": ("month", 0, "value"), "day": ("dayOfMonth", 0, "value"), "mod": ("mod", 1, "value"), "first_day_of_week": ("firstDayOfWeek", 0, "value"),
          "cos": ("cos", 0, "value"), "tan": ("tan", 0, "value"), "asin": ("asin", 0, "value"), "acos": ("acos", 0, "value"), "atan": ("atan", 0, "value"), "exp": ("exp", 0, "value"),
          "hour": ("hour", 0, "value"), "minute": ("minute", 0, "value"), "second": ("second", 0, "value"), "microsecond": ("microsecond", 0, "value"),
          "week_of_year": ("weekOfYear", 0, "value"), "day_of_year": ("dayOfYear", 0, "value"), "first_day_of_month": ("firstDayOfMonth", 0, "value"),
          "first_day_of_quarter": ("firstDayOfQuarter", 0, "value"), "first_day_of_year": ("firstDayOfYear", 0, "value"),
          "day_of_week": ("dayOfWeekNumber", 0, "value"), "log": ("log", 0, "value"), "substring": ("substring", 2, "value"), "date": ("datePart", 0, "value"), "most_recent_day_of_week": ("mostRecentDayOfWeek", 1, "value"), "previous_day_of_week": ("previousDayOfWeek", 1, "value"),
          "lstrip": ("ltrim", 0, "value"), "rstrip": ("rtrim", 0, "value"), "repeat": ("repeatString", 1, "value")}
_DURATIONS = {"diff_years": "YEARS", "diff_months": "MONTHS", "diff_days": "DAYS", "diff_weeks": "WEEKS", "diff_hours": "HOURS", "diff_minutes": "MINUTES", "diff_seconds": "SECONDS"}
_UNITS = {"microseconds": "MICROSECONDS", "milliseconds": "MILLISECONDS", "days": "DAYS", "hours": "HOURS", "months": "MONTHS", "years": "YEARS", "minutes": "MINUTES", "seconds": "SECONDS", "weeks": "WEEKS"}
_ADDS = {f"{sign}_{unit}": pure for unit, pure in _UNITS.items() for sign in ("add", "subtract")}
_STRING_TESTS = {"starts_with": "startsWith", "ends_with": "endsWith", "contains": "contains"}


class Translator:
    def __init__(self, props: dict[str, Prop], class_name: str, classes: dict[str, dict[str, Prop]], temporal: str = ""):
        self.root = class_name
        self.date = ""
        self.temporal = temporal  # the axes that the class of the finder is milestoned on: "processing", "business", "bi", or ""
        self.props = {_canonical(p.id): p for p in props.values()}
        self.classes = {c: {_canonical(p.id): p for p in ps.values()} for c, ps in classes.items()}
        self.class_name = class_name
        self.mark_orders: dict[tuple[str, str], list] = {}  # the order that the values of a marked aggregate are reduced in
        self.env: dict[str, object] = {}
        self.params: dict[str, "Nav"] = {}  # the variables of the lambdas of a navigation (``each``), each a row of a class  # the values of the ``let`` nodes: a ``ref`` is the same expression, inlined

    # a value of the query: a Finder, a Col, a Rel, a Sorted, or a literal
    def value(self, node):
        if not isinstance(node, dict):
            return node
        kind = node["kind"]
        if kind == "finder":
            return Finder()
        if kind == "let":
            self.env[node["id"]] = found = self.value(node["value"])
            return found
        if kind == "ref":
            return self.env[node["id"]]
        if kind == "param":
            return self.params.get(node["name"], Param(node["name"]))
        if kind == "attr":
            on = self.value(node["on"])
            if isinstance(on, Param):
                return Col(node["name"], f"${on.name}.{node['name']}")
            raise Unsupported(f"the attribute {node['name']} of a {type(on).__name__}")
        if kind == "interval":
            return Interval(node["value"])
        if kind == "slice":
            return ("slice", node["start"], node["stop"], node.get("step"))
        if kind == "index":
            on, key = self.value(node["on"]), self.value(node["key"])
            if isinstance(on, Rel) and isinstance(key, tuple) and key[0] == "slice" and key[1] is not None and key[2] is not None:
                return Rel(f"{on.pure}->slice({key[1]}, {key[2]})", on.columns, on.ordered, on.props, on.grouped, on.sources)
            if isinstance(on, Col) and isinstance(key, tuple) and key[0] == "slice":
                _, start, stop, step = key
                label = f"Substring {on.label or on.name}"
                if step == -1 and start is None and stop is None:
                    return Col(label, f"{on.expr}->reverseString()")
                if step not in (None, 1):
                    raise Unsupported("a cut of text with a step: Pure's substring has none")
                end = f"{on.expr}->length()" if stop is None else str(stop)
                return Col(label, f"{on.expr}->substring({0 if start is None else start}, {end})")
            if isinstance(on, Col) and isinstance(key, int) and not isinstance(key, bool):
                return Col(f"Substring {on.label or on.name}", f"{on.expr}->substring({key}, {key + 1})")
            if isinstance(on, Rel) and isinstance(key, str):
                return Col(key, key, of=on)  # a column of the result, by name
            raise Unsupported("an index of something that is not a result")
        if kind == "lambda":
            return Lam([p if isinstance(p, str) else p["name"] for p in node["params"]], node["body"])
        if kind == "enum":
            return Literal("raw", f"{node['type']}.{node['name'].capitalize()}")  # Pure's DayOfWeek has Monday, Tuesday...
        if kind in ("date", "datetime", "decimal", "float"):
            return Literal(kind, node["value"])
        if kind == "list":
            return [self.value(item) for item in node["items"]]
        if kind == "call":
            return self.call(node)
        if kind == "binary":
            return self.binary(node)
        if kind == "unary":
            operand = self.value(node["operand"])
            if node["op"] == "~" and isinstance(operand, Col):
                return Col(operand.name, f"!({operand.expr})", "condition")
            raise Unsupported(f"the unary operator {node['op']}")
        raise Unsupported(f"a {kind} node")

    def operand(self, node) -> str:
        found = self.value(node)
        return found.expr if isinstance(found, Col) else _literal(found)

    @staticmethod
    def operand_text(value) -> str:
        """The text of an operand: an aggregate is a mark for the column of the result that has it (what a having reads), until the query says where it is."""
        if isinstance(value, Col) and value.agg:
            return f"«{value.agg}|{value.expr}»"
        return value.expr if isinstance(value, Col) else _literal(value)

    def binary(self, node) -> Col:
        op = node["op"]
        lhs, rhs = self.value(node["left"]), self.value(node["right"])
        if isinstance(lhs, Agg) or isinstance(rhs, Agg):
            aggs = [v for v in (lhs, rhs) if isinstance(v, Agg)]
            if op not in _ARITHMETIC or len({(a.var, a.mapped) for a in aggs}) != 1:
                raise Unsupported("aggregates of different columns, or not an arithmetic of them, in one aggregate")

            def text(v) -> str:
                return (v.text or f"$y->{v.fn}()") if isinstance(v, Agg) else self.operand_text(v)

            return Agg(aggs[0].var, aggs[0].mapped, "", f"({text(lhs)} {_ARITHMETIC[op]} {text(rhs)})")
        left = self.operand_text(lhs)
        right = "" if isinstance(rhs, Interval) else self.operand_text(rhs)
        if op in _COMPARE and isinstance(rhs, Interval):
            if not (isinstance(lhs, Col) and lhs.diff):
                raise Unsupported("an interval compared with something that is not a difference of two dates")
            return Col("Expression", f"(dateDiff({lhs.diff[1]}, {lhs.diff[0]}, DurationUnit.MICROSECONDS) {_COMPARE[op]} {rhs.microseconds})", "condition")
        if op in _COMPARE:
            return Col("Expression", f"({left} {_COMPARE[op]} {right})", "condition")
        if op == "%":
            return Col("Expression", f"{left}->mod({right})")
        if op in ("&", "|"):
            return Col("Expression", f"({left} {'&&' if op == '&' else '||'} {right})", "condition")
        if op in ("+", "-") and isinstance(rhs, Interval):
            amount = rhs.microseconds if op == "+" else -rhs.microseconds
            return Col("Expression", f"{left}->adjust({_literal(amount)}, DurationUnit.MICROSECONDS)")
        if op in _ARITHMETIC:
            both = isinstance(lhs, Col) and isinstance(rhs, Col)
            return Col("Expression", f"({left} {_ARITHMETIC[op]} {right})", diff=(left, right) if op == "-" and both else None)
        if op == "**":
            return Col("Expression", f"({left}->pow({right}))")
        raise Unsupported(f"the operator {op}")

    def call(self, node):
        fn = node["fn"]
        kwargs = {k: self.value(v) for k, v in node["kwargs"].items()}
        if fn["kind"] == "global":
            return self.global_call(fn["name"], [self.value(a) for a in node["args"]], kwargs)
        if fn["kind"] != "attr":
            raise Unsupported(f"a call of a {fn['kind']}")
        name, on = fn["name"], self.value(fn["on"])
        args = [self.value(a) for a in node["args"]]
        if isinstance(on, When):
            return self.when_call(on, name, args, kwargs)
        if isinstance(on, Finder):
            return self.finder_call(name, args, kwargs)
        if isinstance(on, Nav):
            return self.nav_call(on, name, args, kwargs)
        if isinstance(on, (Rel, Grouped)):
            return self.relation_call(on, name, args, kwargs)
        if isinstance(on, Col):
            return self.column_call(on, name, args, kwargs)
        if kwargs:
            raise Unsupported(f"the keywords of {name}")
        raise Unsupported(f"{name} on {type(on).__name__}")

    def global_call(self, name: str, args, kwargs):
        if name == "constant" and len(args) == 1 and not kwargs:
            return Col("Constant", self.arg(args[0]), "condition" if isinstance(args[0], bool) else "value", label=str(args[0]))
        if name in ("today", "now", "first_day_of_this_month", "first_day_of_this_quarter", "first_day_of_this_year") and not args and not kwargs:
            camel = re.sub(r"_(\w)", lambda m: m.group(1).upper(), name)
            return Col("Expression", f"{camel}()")
        if name == "count_all" and not args and not kwargs:
            return Col("Count", "1", agg="count")
        if name == "exists" and len(args) == 2 and not kwargs and isinstance(args[0], Rel):
            return Col("Expression", f"{args[0].pure}->exists({args[1].params[0] + '|' + self.arg(self.body(args[1])) if isinstance(args[1], Lam) else self.arg(args[1])})", "condition")
        if name == "when" and len(args) == 1 and not kwargs and isinstance(args[0], Col):
            return When(pending=args[0].expr)
        raise Unsupported(f"the function {name}")

    def when_call(self, when: When, name: str, args, kwargs=None):
        if name == "alias" and when.pending is None and len(args) == 1:
            return dataclasses.replace(self.conditional(when.branches, None), name=args[0])
        if name == "then" and when.pending is not None and len(args) == 1:
            return When([*when.branches, (when.pending, args[0])])
        if name == "when" and when.pending is None and len(args) == 1 and isinstance(args[0], Col):
            return When(when.branches, args[0].expr)
        if name == "otherwise" and when.pending is None and len(args) == 1:
            return self.conditional(when.branches, args[0])
        if when.pending is None:
            return self.column_call(self.conditional(when.branches, None), name, args, kwargs)  # a function of a case with no otherwise
        raise Unsupported(f"{name} on a when")

    def conditional(self, branches: list[tuple[str, object]], other) -> Col:
        """The Pure ``if`` of the branches, with ``other`` for what none of them takes (a missing value, when there is none)."""
        values = [v for _, v in branches] + ([] if other is None else [other])
        text = "[]" if other is None else self.arg(other)
        for condition, value in reversed(branches):
            text = f"if({condition}, |{self.arg(value)}, |{text})"
        condition = all(isinstance(v, bool) or (isinstance(v, Col) and v.kind == "condition") for v in values)
        return Col("Expression", text, "condition" if condition else "value")

    def windowed(self, cols: list[Col], names: list[str], where: str) -> Rel:
        """The project of the plain columns, then an ``extend`` over a window for each column that a function gives for each row. A window reads the columns
        of the result: one that the query does not project is not there for Legend to read."""
        plain = [(n, c) for n, c in zip(names, cols) if not c.window]
        projected = {c.prop: n for n, c in plain if c.prop}

        def name_of(col: Col) -> str:
            return projected.get(col.prop, col.name) if col.prop else col.name

        specs = ", ".join(f"{_quote(n)}: x|{c.expr}" for n, c in plain)
        pure = f"spec::{self.class_name}.{self.date}{where}->project(~[{specs}])"
        for n, c in zip(names, cols):
            if not c.window:
                continue
            w = c.window
            over = []
            if w.partition:
                over.append(f"~[{', '.join(_quote(name_of(p)) for p in w.partition)}]")
            if w.order:
                over.append(f"[{', '.join(('descending' if o.descending else 'ascending') + '(~' + _quote(name_of(o.expr)) + ')' for o in w.order)}]")
            if w.aggregate:
                column = f"{_quote(n)}: {{p, w, r|$r.{_quote(name_of(w.operand))}}} : y|$y->{_reduce(w.aggregate)}"
            else:
                column = f"{_quote(n)}: {{p, w, r|{w.function.replace('{col}', _quote(name_of(w.operand)))}}}"
            pure += f"->extend(over({', '.join(over)}), ~{column})"
        return Rel(pure, names, props=[c.prop if not c.window else None for c in cols], sources=[(c.expr, c.agg) for c in cols])

    def finder_call(self, name: str, args, kwargs=None):
        if name in ("find_all", "find_for_date_range", "find_for_processing_range"):
            dates = []
            while args and not isinstance(args[0], list):
                dates.append(args[0])  # the dates of a milestoned class: Pure gives them to all()
                args = args[1:]
            if name == "find_all":
                date = self.date = f"all({self.all_dates(dates)})"
            else:
                date = self.date = self.version_range(name, dates)
            if not args or not isinstance(args[0], list):
                raise Unsupported("find_all without a list of columns")
            if len(args) > 2:
                raise Unsupported("find_all with more than a list of columns and a filter")
            cols = [self.conditional(c.branches, None) if isinstance(c, When) and c.pending is None else c for c in args[0]]
            cols = [self.reduced(c) if isinstance(c, Col) else c for c in cols]
            if not all(isinstance(c, Col) for c in cols):
                raise Unsupported("a column that is not a column")
            names, seen = [], {}
            for c in cols:
                seen[c.name] = seen.get(c.name, 0) + 1
                names.append(c.name if seen[c.name] == 1 else f"{c.name}_{seen[c.name]}")
            if len(set(names)) != len(names):
                raise Unsupported("the same column name twice")
            where = ""
            if len(args) == 2:
                if isinstance(args[1], When) and args[1].pending is None:
                    args[1] = self.conditional(args[1].branches, None)
                if not isinstance(args[1], Col):
                    raise Unsupported("a filter that is not a condition")
                where = f"->filter(x|{args[1].expr})"
            # the operand of an aggregate is projected under a name of its own: the column the aggregate gives is not the column it reads
            inner = [f"_{i}" if c.agg else n for i, (n, c) in enumerate(zip(names, cols))]
            if any(c.window for c in cols):
                if any(c.agg for c in cols):
                    raise Unsupported("windows beside aggregates")
                return self.windowed(cols, names, where)
            specs = ", ".join(f"{_quote(i)}: x|{c.expr}" for i, c in zip(inner, cols))
            base = f"spec::{self.class_name}.{date}{where}->project(~[{specs}])"
            sources = [(c.expr, c.agg) for c in cols]
            if any(c.agg for c in cols):
                # a column that reduces the rows of a group: the plain columns are the keys, and the project gives each its values
                orders = [o for c in cols for o in c.order]
                keys = [i for i, c in zip(inner, cols) if not c.agg]
                specs = ", ".join([f"{_quote(i)}: x|{c.expr}" for i, c in zip(inner, cols)] + [f"_o{k}: x|{o.expr.expr}" for k, o in enumerate(orders)])
                base = f"spec::{self.class_name}.{date}{where}->project(~[{specs}])"
                if orders:  # the values of a group reach the aggregate in this order
                    base += f"->sort([{', '.join(('descending' if o.descending else 'ascending') + f'(~_o{k})' for k, o in enumerate(orders))}])"
                aggs = ", ".join(f"{_quote(n)}: x|$x.{_quote(i)} : y|{c.reducer or '$y->' + _reduce(c.agg)}" for n, i, c in zip(names, inner, cols) if c.agg)
                if keys:
                    pure = f"{base}->groupBy(~[{', '.join(_quote(k) for k in keys)}], ~[{aggs}])"
                else:
                    pure = f"{base}->aggregate(~[{aggs}])"
                return Rel(pure, names, props=[None if c.agg else c.prop for c in cols], grouped=True, sources=sources)
            return Rel(base, names, props=[c.prop for c in cols], sources=sources)
        if name == "count" and not args:
            return Col("Count", "1", agg="count")
        prop = self.props.get(_canonical(name))
        if prop is None:
            raise Unsupported(f"the finder method {name}")
        if prop.target:
            return self.nav_call(Nav(self.root, [], "$x"), name, args, kwargs)
        return Col(prop.display, f"$x.{prop.id}", prop=prop.id)

    def version_range(self, name: str, dates: list) -> str:
        """The versions of a class in a range of dates, which Pure reads with ``allVersionsInRange``: it is of one axis, and takes both ends."""
        if len(dates) != 3:
            raise Unsupported(f"{name} with {len(dates)} dates")
        first, last, other = dates
        if self.temporal == "bi" or other is not None:
            raise Unsupported(f"{name} with the date of the other axis: Pure's allVersionsInRange is of one axis")
        if first is None or last is None:
            raise Unsupported("a range with no start or no end: Pure's allVersionsInRange takes both dates")
        return f"allVersionsInRange({self.pure_date(first)}, {self.pure_date(last)})"

    @staticmethod
    def pure_date(value) -> str:
        if isinstance(value, Literal):
            return value.pure()
        return "%" + str(value).replace(" ", "T")

    def all_dates(self, dates: list) -> str:
        """The dates that ``all()`` is given: the finder gives the business date and then the processing date, and Pure gives the processing date first."""
        def pure(value) -> str:
            if isinstance(value, Literal):
                return value.pure()
            return "%" + str(value).replace(" ", "T")

        if len(dates) == 2:
            business, processing = dates
            given = {"processing": [processing], "business": [business], "bi": [processing, business]}.get(self.temporal, [business or processing])
        else:
            given = dates
        return ", ".join(pure(d) for d in given if d is not None)

    def nav_call(self, nav: "Nav", name: str, args, kwargs=None):
        """A property of the class that a navigation reaches: another navigation, or a column named by the whole path. ``filter`` keeps the related rows that a
        lambda holds for, and a keyword of a navigation is a property that its rows must equal."""
        kwargs = kwargs or {}
        if name == "filter" and len(args) == 1 and isinstance(args[0], Lam) and not kwargs:
            lam = args[0]
            self.params[lam.params[0]] = Nav(nav.cls, [], f"${lam.params[0]}", False)
            try:
                condition = self.body(lam)
            finally:
                del self.params[lam.params[0]]
            return Nav(nav.cls, nav.path, f"{nav.expr}->filter({lam.params[0]}|{self.arg(condition)})", nav.many, False, nav.ids)
        if name in ("exists", "not_exists") and not args and not kwargs:
            return Col("Expression", f"{nav.expr}->{'isNotEmpty' if name == 'exists' else 'isEmpty'}()", "condition")
        prop = self.classes[nav.cls].get(_canonical(name))
        if prop is None:
            raise Unsupported(f"the property {name} of {nav.cls}")
        expr = f"{nav.expr}.{prop.id}"
        step = prop.id.capitalize() if prop.target else prop.display  # a step of a navigation is named from its id, a column from its display name
        path, ids = [*nav.path, step], f"{nav.ids}.{prop.id}" if nav.ids else prop.id
        many = nav.many or prop.multiplicity not in ("1", "0..1")
        if prop.target:
            found = Nav(prop.target, path, expr, many, nav.plain, ids)
            if kwargs:  # ``locations(place="Boston")``: the related rows whose properties are these
                tests = " && ".join(f"$e.{k} == {_literal(v)}" for k, v in kwargs.items())
                return Nav(prop.target, path, f"{expr}->filter(e|{tests})", many, False, ids)
            return found
        if args or kwargs:
            raise Unsupported(f"{name} with arguments on a navigation")
        return Col(" ".join(path), expr if not expr.startswith("$x.") or not nav.plain else expr, prop=ids if nav.plain and nav.expr.startswith("$x") else None, many=many)

    @staticmethod
    def reduced(col: Col) -> Col:
        """A column that is a function of aggregates of one column, or a comparison of them, is one reduce of the values of that column: the
        function or the comparison is written in the reduce, as ``$y->joinStrings(',')->toUpper()`` or ``$y->distinct()->count() == $y->count()``."""
        marks = re.findall(r"«([^|»]*)\|([^»]*)»", col.expr)
        if col.agg or not marks or len({expr for _, expr in marks}) != 1:
            return col
        text = re.sub(r"«([^|»]*)\|([^»]*)»", lambda m: "$y->" + _reduce(m.group(1)), col.expr)
        return dataclasses.replace(col, expr=marks[0][1], agg=marks[0][0], reducer=text, order=col.order or Translator.mark_orders_of.get(marks[0], []))

    mark_orders_of: dict = {}

    def cols(self, values) -> list[Col]:
        if values is None:
            return []
        if not isinstance(values, list) or not all(isinstance(v, Col) for v in values):
            raise Unsupported("a window partitioned by something that is not a column")
        return values

    def sorts(self, values) -> list[Sorted]:
        if values is None:
            return []
        if not isinstance(values, list) or not all(isinstance(v, Sorted) for v in values):
            raise Unsupported("a window ordered by something that is not ascending or descending")
        return values

    def window_function(self, col: Col, name: str, args, kwargs) -> Col:
        """``rank``, ``first``, ``last``, ``shift`` and ``qcut`` of a column, over a window: the Pure of each, and the name the finder gives it."""
        label = col.label or col.name
        window = {"partition": self.cols(kwargs.get("partition_by")), "order": self.sorts(kwargs.get("order_by"))}
        if "fill_value" in kwargs:
            raise Unsupported("Pure's lag and lead have no fill value for the rows that have no row to read")
        if "ascending" in kwargs and window["order"]:
            raise Unsupported("a rank with a direction of its own: Legend's window is ordered by its order")
        if name == "rank" and not window["order"]:
            window["order"] = [Sorted(col, kwargs.get("ascending", True) is False)]  # a rank with no order ranks by the column itself
        if name == "rank":
            method, pct = kwargs.get("method", "min"), kwargs.get("pct", False)
            table = {("min", False): ("rank", "Rank"), ("dense", False): ("denseRank", "Dense Rank"), ("first", False): ("rowNumber", "Row Number"),
                     ("min", True): ("percentRank", "Percent Rank"), ("max", True): ("cumulativeDistribution", "Cume Dist")}
            if (method, pct) not in table:
                raise Unsupported(f"a rank by the method {method}")
            function, title = table[(method, pct)]
            body = f"$p->{function}($r)" if function == "rowNumber" else f"$p->{function}($w, $r)"
            return Col(title, "", window=Window(body, col, **window))
        if name in ("first", "last"):
            window["order"] = window["order"] or [Sorted(col, False)]  # with no order, the window goes by the column itself
            return Col(f"{name.title()} {label}", "", window=Window(f"$p->{name}($w, $r).{{col}}", col, **window))
        if name == "shift" and len(args) == 1 and isinstance(args[0], int):
            function, title = ("lag", "Lag") if args[0] >= 0 else ("lead", "Lead")
            offset = "" if abs(args[0]) == 1 else f", {abs(args[0])}"  # one row is the offset that lag and lead have without one
            return Col(f"{title} {label}", "", window=Window(f"$p->{function}($r{offset}).{{col}}", col, **window))
        if name == "qcut" and len(args) == 1:
            return Col("Quantile", "", window=Window(f"$p->ntile($r, {self.arg(args[0])})", col, **window))
        raise Unsupported(f"the window function {name} with these arguments")

    @staticmethod
    def row_expression(col: Col) -> bool:
        """Whether a column reads the row of the query (``$x...``, or a constant), not the variable of a lambda: what an aggregate of the query reduces."""
        return not col.agg and col.window is None and col.expr != "" and (col.expr.startswith("$x.") or not col.expr.startswith("$"))

    def column_call(self, col: Col, name: str, args, kwargs=None):
        kwargs = kwargs or {}
        if col.agg and name not in ("alias", "ascending", "descending", "over") and not kwargs:
            # a function of an aggregate: the aggregate is a mark in the expression, not a column of the result (a having reads the one that the result gives)
            self.mark_orders[(col.agg, col.expr)] = Translator.mark_orders_of[(col.agg, col.expr)] = col.order
            col = Col(col.name, f"«{col.agg}|{col.expr}»", label=col.label or col.name)
        if col.many and name in _AGGREGATES and not args and not kwargs:
            # an aggregate of the rows that a to-many navigation reaches is a value of each row of the query
            return Col(f"{name.title()} {col.name}", f"{col.expr}->{_AGGREGATES[name]}()", many=False)
        if name in _STATISTICS and self.row_expression(col) and set(kwargs) <= {"ddof"} and not args:
            sample = kwargs.get("ddof", 1) == 1
            fn = _STATISTICS[name] + ("Sample" if sample else "Population")
            return Col(f"{name.replace('_', ' ').title()} {col.label or col.name}", col.expr, agg=fn)
        if name in ("quantile", "percentile") and self.row_expression(col) and len(args) == 1:
            continuous = kwargs.get("method", "linear") == "linear" if name == "quantile" else kwargs.get("continuous", True)
            ascending = True if name == "quantile" else kwargs.get("ascending", True)
            return Col(f"{name.title()} {col.label or col.name}", col.expr,
                       agg=f"percentile({self.arg(args[0])}, {_literal(ascending)}, {_literal(continuous)}")
        if name == "join" and len(args) == 1 and self.row_expression(col):
            return Col(f"Join {col.label or col.name}", col.expr, agg=f"joinStrings({self.arg(args[0])}", order=self.sorts(kwargs.get("order_by")))
        if name == "over" and col.window and not col.window.aggregate and not args and set(kwargs) <= {"partition_by", "order_by"}:
            w = col.window
            order = self.sorts(kwargs["order_by"]) if "order_by" in kwargs else w.order
            return dataclasses.replace(col, window=dataclasses.replace(w, partition=self.cols(kwargs.get("partition_by")) or w.partition, order=order))
        if name == "over" and col.agg and not args and set(kwargs) <= {"partition_by", "order_by"}:
            return dataclasses.replace(col, agg=None, window=Window("", col, col.agg, self.cols(kwargs.get("partition_by")), self.sorts(kwargs.get("order_by"))))
        if name in _WINDOWS and set(kwargs) <= {"partition_by", "order_by", "method", "pct", "ascending", "fill_value"}:
            return self.window_function(col, name, args, kwargs)
        if name in ("ascending", "descending") and "nulls" in kwargs:
            raise Unsupported("Pure's sort has no placement of the missing values (nulls first or last)")
        if kwargs:
            raise Unsupported(f"the keywords of {name}")
        if name == "alias":
            return dataclasses.replace(col, name=args[0])  # the same column, under another name
        if name in ("eq", "ne"):
            return Col("Expression", f"({col.expr} {'==' if name == 'eq' else '!='} {self.arg(args[0])})", "condition")
        if name in ("and_", "or_"):
            return Col("Expression", f"({col.expr} {'&&' if name == 'and_' else '||'} {self.arg(args[0])})", "condition")
        if name in _STRING_FUNCTIONS and not args:
            return Col(f"{name.replace('_', ' ').title()} {col.label or col.name}", f"{col.expr}->{_STRING_FUNCTIONS[name]}()")
        if name in _STRING_TESTS:
            return Col("Expression", f"{col.expr}->{_STRING_TESTS[name]}({self.arg(args[0])})", "condition")
        if name in ("all", "any") and not args and self.row_expression(col):
            return Col(f"{name.title()} {col.label or col.name}", col.expr, agg="forAll(v|$v" if name == "all" else "exists(v|$v")
        if name in _FINDER_AGGREGATES and not args and self.row_expression(col):
            return Col(f"{name.replace('_', ' ').title()} {col.label or col.name}", col.expr, agg=_FINDER_AGGREGATES[name])
        if name == "round" and not args:
            return Col(f"Round {col.label or col.name}", f"{col.expr}->round()")
        if name in _CALLS and (len(args) == _CALLS[name][1]):
            return Col(f"{name.replace('_', ' ').title()} {col.label or col.name}",
                       f"{col.expr}->{_CALLS[name][0]}({', '.join(self.arg(a) for a in args)})", _CALLS[name][2])
        if name in ("is_true", "is_false") and not args:
            return Col("Expression", f"({col.expr} == {'true' if name == 'is_true' else 'false'})", "condition")
        if name == "day_of_week_name" and not args:
            return Col(f"Day Of Week Name {col.label or col.name}", f"{col.expr}->dayOfWeek()->toString()")
        if name == "is_not_none" and not args:
            return Col("Expression", f"{col.expr}->isNotEmpty()", "condition")
        if name == "substring" and len(args) == 1:
            return Col(f"Substring {col.label or col.name}", f"{col.expr}->substring({self.arg(args[0])})")
        if name == "is_none" and not args:
            return Col("Expression", f"{col.expr}->isEmpty()", "condition")
        if name == "is_not_in" and len(args) == 1 and isinstance(args[0], list):
            return Col("Expression", f"!({col.expr}->in([{', '.join(self.arg(a) for a in args[0])}]))", "condition")
        if name == "atan2" and len(args) == 1:
            return Col(f"Atan2 {col.label or col.name}", f"atan2({col.expr}, {self.arg(args[0])})")
        if name == "fill_null" and len(args) == 1:
            return Col(f"Fill Null {col.label or col.name}", f"if({col.expr}->isEmpty(), |{self.arg(args[0])}, |{col.expr})")
        if name == "right" and len(args) == 1:
            return Col(f"Right {col.label or col.name}", f"{col.expr}->substring({col.expr}->length() - {self.arg(args[0])})")
        if name == "left" and len(args) == 1:
            return Col(f"Left {col.label or col.name}", f"{col.expr}->substring(0, {self.arg(args[0])})")
        if name in _DURATIONS and len(args) == 1:
            unit = _DURATIONS[name]
            return Col(f"{name.replace('_', ' ').title()} {col.label or col.name}", f"dateDiff({col.expr}, {self.arg(args[0])}, DurationUnit.{unit})")
        if name in _ADDS and len(args) == 1:
            amount = f"-{self.arg(args[0])}" if name.startswith("subtract") else self.arg(args[0])
            return Col(f"{name.replace('_', ' ').title()} {col.label or col.name}", f"{col.expr}->adjust({amount}, DurationUnit.{_ADDS[name]})")
        if name in _AGGREGATES and not args and col.expr.startswith("$") and not col.expr.startswith("$x."):
            var = re.match(r"\$(\w+)\.", col.expr)
            return Agg(var.group(1) if var else "r", col.expr, _AGGREGATES[name])
        if name in ("ascending", "descending"):
            return Sorted(col, name == "descending")
        if name == "is_in":
            return Col("Expression", f"{col.expr}->in([{', '.join(self.arg(a) for a in args[0])}])", "condition")
        raise Unsupported(f"the column function {name}")

    def aggregate(self, rel: Rel, keys: list[str], kwargs) -> Rel:
        """``groupBy`` (or ``aggregate``, with no keys) of the aggregates ``name=lambda r: r.column.fn()``: each maps a row to a value, and reduces the values."""
        specs = []
        for name, lam in kwargs.items():
            if not isinstance(lam, Lam):
                raise Unsupported("an aggregate that is not a lambda")
            found = self.body(lam)
            if isinstance(found, Agg):
                specs.append(f"{_quote(name)}: {found.var}|{found.mapped} : y|{found.text or '$y->' + found.fn + '()'}")
            else:
                specs.append(f"{_quote(name)}: {lam.params[0]}|{self.arg(found)} : y|$y")  # not an aggregate function: written as it is
        pure = f"{rel.pure}->groupBy(~[{', '.join(_quote(k) for k in keys)}], ~[{', '.join(specs)}])" if keys \
            else f"{rel.pure}->aggregate(~[{', '.join(specs)}])"
        return Rel(pure, [*keys, *kwargs], False, [])

    @staticmethod
    def arg(value) -> str:
        return value.expr if isinstance(value, Col) else _literal(value)

    def body(self, lam: Lam):
        """The value of the body of a lambda, over its parameters."""
        if isinstance(lam.body, dict) and lam.body.get("kind") == "literal":
            return lam.body["value"]
        return self.value(lam.body)  # a plain value (``lambda a, b: 5``) is itself

    def relation_call(self, rel, name: str, args, kwargs=None):
        kwargs = kwargs or {}
        if isinstance(rel, Grouped):
            if name == "aggregate":
                return self.aggregate(rel.rel, rel.keys, kwargs)
            raise Unsupported(f"{name} on a group_by")
        if name == "filter" and args and all(isinstance(a, Lam) for a in args) and not kwargs:
            conditions = [f"({self.arg(self.body(lam))})" for lam in args]
            return Rel(f"{rel.pure}->filter({args[0].params[0]}|{' && '.join(conditions) if len(conditions) > 1 else conditions[0][1:-1]})", rel.columns, rel.ordered, rel.props)
        if name == "extend" and not args and kwargs and all(isinstance(v, Lam) for v in kwargs.values()):
            columns = ", ".join(f"{_quote(n)}: {lam.params[0]}|{self.arg(self.body(lam))}" for n, lam in kwargs.items())
            return Rel(f"{rel.pure}->extend(~[{columns}])", [*rel.columns, *kwargs], rel.ordered, [*rel.props, *[None] * len(kwargs)])
        if name == "join" and len(args) == 2 and isinstance(args[0], Rel):
            kind = _JOINS.get(str(kwargs.get("how", "inner")))
            if kind is None:
                raise Unsupported(f"a join of the kind {kwargs.get('how')}")
            lam = args[1] if isinstance(args[1], Lam) else Lam(["a", "b"], {"kind": "literal", "value": args[1]})
            return Rel(f"{rel.pure}->join({args[0].pure}, JoinKind.{kind}, {{{', '.join(lam.params)}|{self.arg(self.body(lam))}}})",
                       rel.columns + args[0].columns, False, [])
        if name == "group_by" and not kwargs and rel.grouped and all(isinstance(a, Col) for a in args):
            return rel  # the plain columns of the result are its keys: the group_by only says so
        if name == "group_by" and not kwargs:
            keys = []
            for key in args:
                col = self.body(key) if isinstance(key, Lam) else key
                column = col.name if isinstance(col, Col) and (isinstance(key, Lam) and re.fullmatch(r"\$\w+\.\w+", col.expr) or col.name in rel.columns) else None
                if column is None and isinstance(key, Lam) and isinstance(col, Col) and col.name != "Expression" and col.expr.startswith("$"):
                    # an expression with a name of its own (``r.sym.length().alias("size")``) is a column made first, and the rows are grouped by it
                    rel = Rel(f"{rel.pure}->extend(~{_quote(col.name)}: {key.params[0]}|{col.expr})", [*rel.columns, col.name], rel.ordered, [*rel.props, None])
                    column = col.name
                if column is None:
                    raise Unsupported("a group_by key that is not a column of the result")
                keys.append(column)
            return Grouped(rel, keys)
        if name == "aggregate":
            return self.aggregate(rel, [], kwargs)
        if name == "concatenate" and len(args) == 1 and isinstance(args[0], Rel):
            union = f"{rel.pure}->concatenate({args[0].pure})"
            return Rel(union if kwargs.get("all") is True else f"{union}->distinct()", rel.columns, False, rel.props)
        if name == "distinct" and not args and not kwargs:
            return Rel(f"{rel.pure}->distinct()", rel.columns, rel.ordered, rel.props, rel.grouped, rel.sources)
        if name == "having" and args and all(isinstance(a, Col) for a in args) and rel.grouped:
            condition = args[0].expr if len(args) == 1 else " && ".join(a.expr for a in args)
            for column, prop in zip(rel.columns, rel.props):
                if prop:
                    condition = condition.replace(f"$x.{prop}", f"$x.{_quote(column)}")
            for agg, expr in set(re.findall(r"«([^|»]*)\|([^»]*)»", condition)):
                found = next((n for n, (e, a) in zip(rel.columns, rel.sources) if (e, a) == (expr, agg)), None)
                if found is None:
                    raise Unsupported("a having on an aggregate that the result does not give")
                condition = condition.replace(f"«{agg}|{expr}»", f"$x.{_quote(found)}")
            return Rel(f"{rel.pure}->filter(x|{condition})", rel.columns, rel.ordered, rel.props, rel.grouped, rel.sources)
        if name == "select" and args and all(isinstance(a, str) for a in args) and not kwargs:
            return Rel(f"{rel.pure}->select(~[{', '.join(_quote(a) for a in args)}])", list(args), rel.ordered, [None] * len(args))
        if name == "nearest":
            raise Unsupported("vector search (nearest): Legend has no vector type or distance functions, so it is left with the embedding specs")
        if name == "to_view":
            raise Unsupported("Legend has no equivalent of to_view: it has no views to create and read back")
        if name == "slice" and len(args) == 2:
            return Rel(f"{rel.pure}->slice({args[0]}, {args[1]})", rel.columns, rel.ordered, rel.props)
        if name == "order_by":
            keys = []
            for s in args:
                if not isinstance(s, Sorted):
                    raise Unsupported("order_by of something that is not ascending or descending")
                # sorted as the query says, by the column it names: when the result has no such column, Legend says so
                column = next((n for n, p in zip(rel.columns, rel.props) if p is not None and p == s.expr.prop), None)
                column = column or next((n for n, (e, a) in zip(rel.columns, rel.sources) if a is not None and (e, a) == (s.expr.expr, s.expr.agg)), s.expr.name)
                keys.append(f"{'descending' if s.descending else 'ascending'}(~{_quote(column)})")
            return Rel(f"{rel.pure}->sort([{', '.join(keys)}])", rel.columns, True, rel.props, rel.grouped, rel.sources)
        if name in ("limit", "offset"):
            return Rel(f"{rel.pure}->{'limit' if name == 'limit' else 'drop'}({args[0]})", rel.columns, rel.ordered, rel.props, rel.grouped, rel.sources)
        raise Unsupported(f"the query function {name}")


def _reduce(agg: str) -> str:
    """The call that reduces the values of a group: ``count()``, or a call that has its arguments already (``percentile(0.5, true, true``, closed here)."""
    if "(" not in agg:
        return agg + "()"
    return agg + ")" * (agg.count("(") - agg.count(")"))


def _quote(name: str) -> str:
    return name if re.fullmatch(r"[A-Za-z_]\w*", name) else "'" + name.replace("'", "\\'") + "'"


# --- the files -------------------------------------------------------------------------------------------------------------------------------

_GENERATED: dict[str, Path] = {}


def _data_file(suite: str, csv: str) -> Path:
    """The CSV of a table: in the specs' data, or made by the script that the suite names (``generate`` in its suite.json, as the data is not checked in)."""
    shipped = SPECS / "data" / csv
    if shipped.exists():
        return shipped
    script = json.loads((SPECS / suite / "suite.json").read_text(encoding="utf-8")).get("generate")
    if script is None:
        raise FileNotFoundError(shipped)
    if suite not in _GENERATED:
        out = Path(tempfile.mkdtemp(prefix=f"{suite}-"))
        subprocess.run([sys.executable, "-I", str(SPECS / script), "--out", str(out)], check=True, capture_output=True)
        _GENERATED[suite] = out
    return _GENERATED[suite] / csv


def _postgres_table_files(suite: str) -> list[str]:
    suite_json = json.loads((SPECS / suite / "suite.json").read_text(encoding="utf-8"))
    return [f"{key if '.' in key else 'main.' + key}={csv}" for key, csv in suite_json["data"].items()]


def _java_string(text: str) -> str:
    return '"' + text.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n") + '"'


def _class_name(suite: str, group: str) -> str:
    return "".join(part.capitalize() for part in re.split(r"[_\W]+", f"{suite}_{group}")) + "Test"


def generate(suite: str, report: dict[str, dict[str, int]]) -> None:
    resources = OUT / "resources" / suite
    shutil.rmtree(resources, ignore_errors=True)
    (resources / "data").mkdir(parents=True)
    (resources / "expected").mkdir()
    # the suite's tables, as PostgreSQL spells them
    shutil.copy(POSTGRES_SQL / suite / "schema.sql", resources / "schema.postgres.sql")
    shutil.copy(DUCKDB_SQL / suite / "schema.sql", resources / "schema.duckdb.sql")
    (resources / "models").mkdir()
    tables = []
    for entry in _postgres_table_files(suite):
        table, csv = entry.split("=")
        shutil.copy(_data_file(suite, csv), resources / "data" / f"{table}.csv")
        tables.append(table)
    (resources / "tables.txt").write_text("\n".join(tables) + "\n", encoding="utf-8")

    pure_by_mapping: dict[tuple[str, str], tuple[str, dict[str, Prop], str, dict[str, dict[str, Prop]], str]] = {}
    java_dir = OUT / "java" / "generated"
    java_dir.mkdir(parents=True, exist_ok=True)
    for stale in java_dir.glob(f"{_class_name(suite, '')[:-4]}*"):
        stale.unlink()
    for group_dir in sorted(p for p in (SPECS / suite).iterdir() if p.is_dir()):
        tests, counts = [], report.setdefault(suite, {})
        for spec_file in sorted(group_dir.glob("*.json")):
            spec = json.loads(spec_file.read_text(encoding="utf-8"))
            method = "t_" + re.sub(r"\W", "_", spec["name"])
            reason = None
            pure = None
            ordered = False
            try:
                for backend in ("postgres", "legend"):
                    if backend in spec.get("skip", {}):
                        raise Unsupported(f"skipped for {backend}: {spec['skip'][backend]}")
                mapping_file, root = spec["mapping"], spec["finder"].removesuffix("Finder")
                if (mapping_file, root) not in pure_by_mapping:
                    mapping = read_mapping(MODELS.parent / "mappings" / mapping_file)
                    pure_by_mapping[mapping_file, root] = pure_text(mapping, root)
                model_pure, props, class_name, classes, temporal = pure_by_mapping[mapping_file, root]
                rel = Translator(props, class_name, classes, temporal).value(spec["query"])
                if isinstance(rel, Grouped):
                    rel = Rel(f"{rel.rel.pure}->groupBy(~[{', '.join(_quote(k) for k in rel.keys)}], ~[])", rel.keys, False, [None] * len(rel.keys))
                if isinstance(rel, Col) and rel.of is not None:
                    rel = Rel(f"{rel.of.pure}->select(~[{_quote(rel.name)}])", [rel.name], rel.of.ordered, [None])
                if not isinstance(rel, Rel):
                    raise Unsupported("a query that is not a relation")
                if "«" in rel.pure:
                    raise Unsupported("an aggregate inside an expression that no reduce can say")
                ordered = rel.ordered
                pure = f"###Pure\nfunction spec::query(): Any[*]\n{{\n  {rel.pure}\n}}\n"
                model_resource = f"{suite}/models/{Path(mapping_file).stem}_{root}.pure"  # the model, compiled once for all the queries that read it
                (OUT / "resources" / model_resource).write_text(model_pure, encoding="utf-8")
            except Unsupported as why:
                reason = str(why)
            except KeyError as why:
                reason = f"not read: {why!r}"
            counts["translated" if reason is None else "skipped"] = counts.get("translated" if reason is None else "skipped", 0) + 1
            if reason is not None:
                counts[reason] = counts.get(reason, 0) + 1
                tests.append(f'    @Test\n    @Ignore({_java_string(reason)})\n    public void {method}() {{}}\n')
                continue
            sql_name = f"{suite}/{group_dir.name}/{spec['name']}"
            if "error" in spec:
                error = spec["error"]
                tests.append(f"    @Test\n    public void {method}() throws Exception {{\n"
                             f"        LegendHarness.assertError({_java_string(model_resource)}, {_java_string(pure)}, {_java_string(error['kind'])}, {_java_string(error['message'])});\n    }}\n")
                continue
            expected = f"{suite}/expected/{group_dir.name}/{spec['name']}.csv"
            (resources / "expected" / group_dir.name).mkdir(exist_ok=True)
            shutil.copy(group_dir / spec["result"], resources / "expected" / group_dir.name / f"{spec['name']}.csv")
            tests.append(f"    @Test\n    public void {method}() throws Exception {{\n"
                         f"        LegendHarness.assertRows({_java_string(expected)}, LegendHarness.run({_java_string(model_resource)}, {_java_string(pure)}, {_java_string(sql_name)}), {str(ordered).lower()});\n    }}\n")
        cls = _class_name(suite, group_dir.name)
        (java_dir / f"{cls}.java").write_text(
            "package generated;\n\nimport datafinder.LegendHarness;\nimport org.junit.BeforeClass;\nimport org.junit.Ignore;\nimport org.junit.Test;\n\n"
            f"// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/{suite}/{group_dir.name}: do not edit.\n"
            f"public class {cls} {{\n    @BeforeClass\n    public static void load() throws Exception {{\n        LegendHarness.loadSuite({_java_string(suite)});\n    }}\n\n"
            + "\n".join(tests) + "}\n", encoding="utf-8")


def main(argv: list[str]) -> None:
    report: dict[str, dict[str, int]] = {}
    for suite in argv or SUITES:
        generate(suite, report)
    for suite, counts in report.items():
        print(f"{suite}: {counts.get('translated', 0)} translated, {counts.get('skipped', 0)} skipped")
        reasons = sorted(((n, r) for r, n in counts.items() if r not in ("translated", "skipped")), reverse=True)
        for n, reason in reasons[:200]:
            print(f"  {n:4d}  {reason}")


if __name__ == "__main__":
    main(sys.argv[1:])
