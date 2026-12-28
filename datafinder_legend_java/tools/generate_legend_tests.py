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
import csv as csv_module
import json
import datetime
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
    relation: "Relation | None" = None  # a class mapped to a query: what the query gives
    query: str | None = None  # the name of that query


@dataclass
class _Head:
    """The heading of a query: its name, its class, the set it is of (a class that is a union) and the scheme that milestones it."""
    name: str
    cls: str
    set_id: str | None
    scheme: str | None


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
    raw: str = ""  # the whole condition of a join that a query writes
    target_set: str | None = None  # the set of the class that the association reaches

    @property
    def join_name(self) -> str:
        clean = re.sub(r"\W+", "_", self.name).strip("_")
        sets = "_".join(x for x in (self.set_id, self.target_set) if x)
        return f"{clean}_{sets}_{self.hop}" if sets else f"{clean}_{self.hop}"


@dataclass
class Mapping:
    name: str
    models: list[Path]
    tables: list[Table]
    joins: list[Join]
    queries: bool = False  # a class mapped to a query that is not one of the sets of a union
    embedded_joins: bool = False  # an association of a property that is embedded in a class
    filters: list[tuple[str, str]] = field(default_factory=list)  # the filters of the database (name, condition)
    sets: list[Table] = field(default_factory=list)  # the sets of the classes that are the union of several queries


# the columns of a milestoned table that stand in place of the scheme's, by the property they are mapped to
_SCHEME_COLUMNS = {"validFrom": "processing_start", "validTo": "processing_end", "businessFrom": "business_date_from", "businessThru": "business_date_to",
                   "businessDate": "business_date"}


def _table_scheme(scheme: dict[str, str], rows: list[list[str]], inside: str) -> dict[str, str]:
    """The milestoning of a table: its scheme, with the columns that the table maps to ``validFrom``, ``businessFrom``... in place of the scheme's (a business
    date in place of a business range replaces the range), and the infinities that its heading gives (``business_infinity: 9999-12-31``)."""
    if not scheme:
        return scheme
    scheme = dict(scheme)
    for r in rows:
        if len(r) > 4 and r[4] in _SCHEME_COLUMNS:
            scheme[_SCHEME_COLUMNS[r[4]]] = r[0]
    if any(len(r) > 4 and r[4] == "businessDate" for r in rows):
        scheme.pop("business_date_from", None)
        scheme.pop("business_date_to", None)
    for kind, key in (("business_infinity", "business_infinite_datetime"), ("processing_infinity", "processing_infinite_datetime")):
        found = re.search(rf"{kind}:\s*([\d\-: ]+?)\s*(?:,|$)", inside)
        if found:
            scheme[key] = found.group(1)
    return scheme


@dataclass
class _AssociationSource:
    name: str
    source_class: str


def _associations_of(model_path: Path) -> list[_AssociationSource]:
    """The associations a model file has, with the class each starts from (the owner of its first property)."""
    lines, found = model_path.read_text(encoding="utf-8").splitlines(), []
    for i, line in enumerate(lines):
        if line.startswith("### Association:"):
            j = i + 1
            while not lines[j].startswith("|"):
                j += 1
            row = _rows(lines, j)[0][0]  # Name, Source, ...
            found.append(_AssociationSource(row[0], row[1]))
    return found


def read_mapping(path: Path) -> Mapping:
    lines, models, tables, joins, schema = path.read_text(encoding="utf-8").splitlines(), [], [], [], "main"
    sets: list[Table] = []
    set_aliases: dict[str, dict[str, str]] = {}
    plans: dict[str, Relation] = {}
    set_queries: dict[str, tuple[str, dict[str, str]]] = {}  # the query of a set: the table it reads, and the column of the table that each of its columns is
    current = [""]  # the table that the next association starts from
    schemes: dict[str, dict[str, str]] = {}
    store_schemes: dict[str, dict[str, str]] = {}  # the schemes of the data store, which each schema starts from
    name = lines[0].lstrip("# ").strip()
    i = 0
    while i < len(lines):
        line = lines[i]
        if line.startswith("## Model:"):
            models.append((path.parent / line.split(":", 1)[1].strip()).resolve())
        elif line.startswith("## DataStore:"):
            schemes, store_schemes = {}, {}
        elif line.startswith("| Scheme"):
            header = [c.strip() for c in line.strip().strip("|").split("|")]
            rows, i = _rows(lines, i)
            for r in rows:
                schemes[r[0]] = {h: v for h, v in zip(header[1:], r[1:]) if v}
            if schema == "main":  # the data store's own: every schema has it, unless it defines one of the same name
                store_schemes = dict(schemes)
            continue
        elif line.startswith("### Schema:"):
            schema = line.split(":", 1)[1].strip()
            schemes = dict(store_schemes)  # what a schema defines is its own
        elif line.startswith("#### Query:"):
            head = re.match(r"#### Query:\s*(\w+)\s*(?:→|->)\s*(\w+)\s*(?:\((.*)\))?", line)
            assert head, line
            inside = head.group(3) or ""  # ``set: p, milestoning: business_snapshot`` (each is optional)
            set_of, scheme_of = re.search(r"set:\s*(\w+)", inside), re.search(r"milestoning:\s*(\w+)", inside)
            head = _Head(head.group(1), head.group(2), set_of.group(1) if set_of else None, scheme_of.group(1) if scheme_of else None)
            if head.set_id is None:
                sql, j = "", i + 1
                end = i + 3
                while not lines[end].startswith("```"):
                    end += 1
                sql = " ".join(x.strip() for x in lines[i + 3:end])
                j = end
                while not lines[j].startswith("|"):
                    j += 1
                rows, i = _rows(lines, j)
                by_name = {t.name: t for t in tables}
                relation, reason = None, None
                try:
                    relation = _relation(_SqlParser(sql).select(), plans, by_name)
                except Unsupported as why:
                    reason = str(why)
                columns = [Column(r[0], r[1], r[2] == "PK", r[3] != "N", r[4]) for r in rows]
                one = Table(schema, relation.base if relation else head.name, head.cls, columns, head.scheme, schemes.get(head.scheme or "", {}),
                            None, reason, relation, head.name)
                sets.append(one)
                if relation:
                    plans[head.name] = relation
                    current[0] = relation.base
                continue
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
            table = found.group(2) if found else head.name
            sets.append(Table(schema, table, head.cls, [Column(alias.get(r[0], r[0]), r[1], r[2] == "PK", r[3] != "N", r[4], literals.get(r[0])) for r in rows],
                              head.scheme, schemes.get(head.scheme or "", {}), head.set_id, reason, None, head.name))
            set_aliases[head.set_id] = alias
            set_queries[head.name] = (table, alias)
            continue
        elif line.startswith("#### Association:"):
            j = i + 1
            while not lines[j].startswith("|"):
                j += 1
            rows, i = _rows(lines, j)
            named = re.match(r"#### Association:\s*(\w+)\s*(?:\(embedded in[^)]*\))?\s*(?:\(source set:\s*(\w+)(?:,\s*target set:\s*(\w+))?\))?", line)
            assert named, line
            set_id, target_set = named.group(2), named.group(3)
            chosen = next((t for t in sets if t.set_id == set_id), None) if set_id else None
            source = chosen.name if chosen else current[0] or tables[-1].name
            if not chosen and rows:
                # the association starts from the table of the class that the model says it starts from, if that has the column
                owner = re.search(r"\(embedded in\s*(\w+)\.", line)  # an association of an embedded object starts from the row of the class that holds it
                from_class = owner.group(1) if owner else next((a.source_class for m in models for a in _associations_of(m) if a.name == named.group(1)), None)
                of_class = next((t.name for t in tables if t.class_name == from_class and any(c.name == rows[0][0] for c in t.columns)), None)
                if of_class:
                    source = of_class
            if not chosen and rows and not any(c.name == rows[0][0] for t in tables if t.name == source for c in t.columns):
                # the association starts from the nearest table before it that has the column (a query's table may be another than the class's)
                source = next((t.name for t in reversed(tables) if any(c.name == rows[0][0] for c in t.columns)), source)
            for hop, r in enumerate(rows, 1):  # each row is a hop, from the table the one before reached
                first = set_aliases.get(set_id or "", {}).get(r[0], r[0]) if hop == 1 else r[0]
                joins.append(Join(named.group(1), hop, schema, source, first, r[1], r[2], r[3] if len(r) > 3 else "", set_id, "", target_set))
                source = r[1]
            continue
        elif line.startswith("#### Table:"):
            head = re.match(r"#### Table:\s*(\w+)\s*(?:(?:→|->)\s*(\w+))?\s*(?:\((.*)\))?", line)
            assert head, line
            inside = head.group(3) or ""  # ``milestoning: bitemporal, business_infinity: 9999-12-31`` (each is optional)
            scheme_of = re.search(r"milestoning:\s*(\w+)", inside)
            j = i + 1
            while not lines[j].startswith("|"):
                j += 1
            rows, i = _rows(lines, j)
            scheme = _table_scheme(schemes.get(scheme_of.group(1), {}) if scheme_of else {}, rows, inside)
            tables.append(Table(schema, head.group(1), head.group(2), [Column(r[0], r[1], r[2] == "PK", r[3] != "N", r[4]) for r in rows], scheme_of.group(1) if scheme_of else None, scheme))
            current[0] = head.group(1)
            continue
        i += 1
    for one in sets:
        if one.relation is None:
            continue
        rel = one.relation
        base = next(t for t in tables if t.name == rel.base)
        if one.milestoning:  # the table of the query is milestoned as the query says, and keyed by the key the query gives
            base.milestoning, base.scheme = one.milestoning, one.scheme
            for c in one.columns:
                d = rel.defs.get(c.name)
                if c.key and d and d[0] == "col":
                    for b in base.columns:
                        if b.name == d[3]:
                            b.key = True
        for n, (joined, (condition, schema_of_joined)) in enumerate(rel.joined.items(), 1):
            joins.append(Join(f"{one.query}", n, schema_of_joined, rel.base, "", joined, "", "", None, _db_text(condition)))
    for one in sets:  # a set of a milestoned class milestones the table that it reads
        if one.relation is None and one.milestoning:
            base = next(t for t in tables if t.name == one.name)
            base.milestoning, base.scheme = one.milestoning, one.scheme
            for c in one.columns:
                for b in base.columns:
                    if c.key and b.name == c.name:
                        b.key = True
    for j in joins:
        if j.target_table in set_queries:  # a join to the query of a set reads the table the query reads
            j.target_table, alias = set_queries[j.target_table]
            j.target_column = alias.get(j.target_column, j.target_column)
    for j in joins:
        if j.target_table in plans:  # a join to a query reads the table it reads
            target = plans[j.target_table]
            found = target.defs.get(j.target_column)
            if found and found[0] == "col":
                j.target_table, j.target_column = target.base, found[3]
    return Mapping(name, models, tables, joins, False,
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


_PLAIN: set[str] = set()  # the columns that a milestoning names: Pure finds them by the name as the milestoning writes it, so they are written as they are


def _q(name: str) -> str:
    """A column name as the schema spells it: quoted when it has capitals, as the DDL of the suites quotes it. (``DATE`` is a word of Pure's grammar that
    a quoted name cannot be looked up by in a milestoning, so it is written as it is.)"""
    return name if name == name.lower() or name == "DATE" or name in _PLAIN else f'"{name}"'


def _quote_tables(mapping: Mapping, text: str) -> str:
    """The tables that have capitals in their names are quoted, as the DDL of the suites quotes them: a name that is not quoted is folded to lower case
    by a database that folds (PostgreSQL), and the table is not found."""
    for name in {t.name for t in mapping.tables if t.name != t.name.lower() and re.fullmatch(r"\w+", t.name)}:
        text = re.sub(rf'(?<![\w"])(\w+)\.{name}\b', rf'\1."{name}"', text)  # a schema's table
        text = re.sub(rf'(?m)^(\s*Table ){name}$', rf'\1"{name}"', text)  # its declaration
    return text


def _ms(name: str) -> str:
    """A column name in a milestoning: Pure takes the name there as it is, and finds the column of that name."""
    return name


def _mult(multiplicity: str) -> str:
    return "[1]" if multiplicity == "1" else f"[{multiplicity}]"


def pure_text(mapping: Mapping, root: str) -> tuple[str, dict[str, Prop], str, dict[str, dict[str, Prop]]]:
    """The Pure of the suite's model, database, mapping and runtime, the properties of the class that a finder reads (a navigation is a property with
    a target), its Pure name, and the properties of each class."""
    _PLAIN.clear()
    _PLAIN.update(v for t in [*mapping.tables, *mapping.sets] if t.milestoning for v in t.scheme.values() if re.fullmatch(r"\w+", v))
    model = Model()
    for path in mapping.models:
        model.merge(read_model(path))
    # the classes that are mapped, the ones they extend, and the ones that an embedded property reads
    needed: list[str] = []

    def need(name: str) -> None:
        for c in model.ancestors(name):
            if c not in needed:
                needed.append(c)

    mapped_all = [t for t in mapping.tables if t.class_name] + mapping.sets
    # the model has the class of the query, the classes that it reaches by an association, the classes that extend it, and what they reach in turn
    need(root)
    while True:
        before = len(needed)
        for c in list(needed):
            for a in model.associations:
                if a.source == c:
                    need(a.target)
                if a.target == c and a.target_prop is not None:
                    need(a.source)
            for other in model.classes:
                if c in model.ancestors(other):
                    need(other)
        for t in mapped_all:  # an embedded property reads the classes that its path goes through
            if t.class_name in needed:
                for column in t.columns:
                    klass = t.class_name
                    for step in column.prop.split(".")[:-1]:
                        nav = {p.id: p for p in model.navigations(klass)}.get(step)
                        if nav is None:
                            break
                        klass = nav.target
                        need(klass)
        if len(needed) == before:
            break
    mapped_tables = [t for t in mapped_all if t.class_name in needed]
    for one in mapped_tables:
        if one.unsupported:
            raise Unsupported(one.unsupported)
    known = {t.name for t in mapping.tables}
    for j in mapping.joins:
        if j.target_table not in known:
            raise Unsupported(f"the mapping joins to the set of a query ({j.target_table}), not to a table")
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
                if prop.id not in {p.id for p in extra.get(t.class_name, [])}:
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
    for a in associations:  # a table joined to itself is read in the other direction by a join of its own
        if a not in one_way and a.target_prop is not None and _self_joined(mapping, a.name):
            for j in reversed([j for j in mapping.joins if j.name == a.name]):
                out.append(f"  Join {j.join_name}_back({_join_text(mapping, j, reverse=True)})")
    for t in mapped_tables:
        if t.relation and t.relation.where:
            for f in _filters(mapping, t):
                out.append(f"  Filter {f[0]}({f[2]})")
    out += [")", "", "###Mapping", "Mapping spec::Mapping", "("]
    # an embedded property that is also an association (the account of a trade, with its name in the trade and its id in the account): Pure's embedded mapping says
    # ``Otherwise`` the properties it does not have are read through the join, to the set of the class it reaches, which needs an id
    def otherwise_of(t: Table, first: str):
        return next((a for a in associations if a not in one_way and a.source == t.class_name and a.source_prop.id == first
                     and any(j.name == a.name for j in mapping.joins) and not any(m.class_name == a.target and m.set_id for m in mapped_tables)), None)
    def embedded_associations(t: Table) -> dict[str, tuple]:
        """For each embedded path of the table (``account``, ``account.branch``) that is an association: (the association, the joins from the table to it)."""
        found: dict[str, tuple] = {}
        def walk(klass: str, path: list[str], before: str):
            deeper = {c.prop.split(".")[len(path)] for c in t.columns if "." in c.prop and c.prop.split(".")[:len(path)] == path and len(c.prop.split(".")) > len(path) + 1}
            for prop in sorted(deeper):
                a = next((a for a in associations if a not in one_way and a.source == klass and a.source_prop.id == prop
                          and any(j.name == a.name for j in mapping.joins) and not any(m.class_name == a.target and m.set_id for m in mapped_tables)), None)
                if a is None:
                    continue
                hops = _hops(mapping, a.name, t.set_id if not path else None)
                joined = f"{before} > {hops}" if before else hops
                found[".".join([*path, prop])] = (a, joined)
                walk(a.target, [*path, prop], joined)
        walk(t.class_name, [], "")
        return found
    otherwise_sets = {a.target: f"{a.target[0].lower()}{a.target[1:]}Set" for t in mapped_tables for a, _ in embedded_associations(t).values()}
    for t in mapped_tables:
        by_prop = {c.prop: c for c in t.columns}
        mapped = [p for p in scalar[t.class_name] if p.id in by_prop]
        embedded = [c for c in t.columns if "." in c.prop]
        set_id = t.set_id or otherwise_sets.get(t.class_name)
        out += [f"  spec::{t.class_name}{'[' + set_id + ']' if set_id else ''}: Relational", "  {"]
        header = []
        key = f"{t.schema}.{t.name}"
        if t.relation:
            rel = t.relation
            for name, join, text in _filters(mapping, t):
                header.append(f"    ~filter {'[spec::DB]@' + join + ' | ' if join else ''}[spec::DB]{name}")
            if rel.distinct:
                header.append("    ~distinct")
            if rel.group:
                header.append(f"    ~groupBy({', '.join(_dyna(g, key) for g in rel.group)})")
        lines = [f"    {p.id}: {_dyna(t.relation.defs[by_prop[p.id].name], key) if t.relation else by_prop[p.id].literal or f'[spec::DB]{t.schema}.{t.name}.{_q(by_prop[p.id].name)}'}" for p in mapped]
        for a in one_way:
            if a.source not in model.ancestors(t.class_name):
                continue
            targets = list(dict.fromkeys(j.target_set for j in mapping.joins if j.name == a.name and j.set_id == t.set_id and j.target_set))
            if targets:  # the sets of the class that it reaches: a property for each, which Pure writes with the id of the target set
                lines += [f"    {a.source_prop.id}[{target}]: [spec::DB]{_hops(mapping, a.name, t.set_id, target)}" for target in targets]
            elif _hops(mapping, a.name, t.set_id):
                lines.append(f"    {a.source_prop.id}: [spec::DB]{_hops(mapping, a.name, t.set_id)}")
        for first in dict.fromkeys(c.prop.split(".")[0] for c in embedded):
            owner = navigations[t.class_name][first].target
            text = _embedded(first, [c for c in embedded if c.prop.split(".")[0] == first], 0, t, "    ", owner, navigations, one_way, mapping,
                             {k: f"[{otherwise_sets[a.target]}]: [spec::DB]{joined}" for k, (a, joined) in embedded_associations(t).items()})
            lines.append(text)
        out += [*header, ",\n".join(lines), "  }"]
    for klass in dict.fromkeys(t.class_name for t in mapped_tables if t.set_id):
        ids = ", ".join(t.set_id for t in mapped_tables if t.class_name == klass and t.set_id)
        out += [f"  *spec::{klass}: Operation", "  {", f"    meta::pure::router::operations::union_OperationSetImplementation_1__SetImplementation_MANY_({ids})", "  }"]
    for a in associations:
        if a in one_way:
            continue
        names = [a.source_prop.id] + ([a.target_prop.id] if a.target_prop is not None else [])
        if not any(j.name == a.name for j in mapping.joins):
            continue  # nothing joins the tables: the properties are read from the row (embedded)
        back = " > ".join(f"@{j.join_name}_back" for j in reversed([j for j in mapping.joins if j.name == a.name]))
        out += [f"  spec::{a.name}: Relational", "  {", "    AssociationMapping", "    (",
                ",\n".join(f"      {n}: [spec::DB]{back if i and _self_joined(mapping, a.name) else _hops(mapping, a.name)}" for i, n in enumerate(names)), "    )", "  }"]
    out += [")", "", "###Runtime", "Runtime spec::Runtime", "{", "  mappings: [ spec::Mapping ];", "  connections:", "  [", "    spec::DB:", "    [",
            "      c1: #{", "        RelationalDatabaseConnection", "        {", "          ${CONNECTION}",
            "        }", "      }#", "    ]", "  ];", "}", ""]
    classes = {c: {p.id: p for p in [*scalar[c], *navigations[c].values()]} for c in needed}
    return _quote_tables(mapping, "\n".join(out)), classes[root], root, classes, temporal.get(root, ("", ""))[1]


def _self_joined(mapping: Mapping, name: str) -> bool:
    found = [j for j in mapping.joins if j.name == name and not j.raw]
    return bool(found) and all(j.source_table == j.target_table for j in found)


def _join_text(mapping: Mapping, j: Join, reverse: bool = False) -> str:
    """The Pure of a join: its equal columns, and its condition (SQL's ``AND``, ``OR`` and ``IS NULL`` are written as Pure writes them, and a column of a
    table is named with its schema)."""
    target = "{target}" if j.target_table == j.source_table else f"{_schema_of(mapping, j.target_table)}.{j.target_table}"  # a table joined to itself
    if j.raw:
        return j.raw
    text = f"{j.schema}.{j.source_table}.{_q(j.target_column if reverse else j.source_column)} = {target}.{_q(j.source_column if reverse else j.target_column)}"
    if j.condition:
        tables = {t.name: t.schema for t in mapping.tables}
        condition = re.sub(r"\b(\w+)\.(\w+)\b", lambda m: f"{tables[m.group(1)]}.{m.group(1)}.{_q(m.group(2))}" if m.group(1) in tables else f"{m.group(1)}.{_q(m.group(2))}", j.condition)
        condition = re.sub(r"\bIS NOT NULL\b", "is not null", condition, flags=re.I)
        condition = re.sub(r"\bIS NULL\b", "is null", condition, flags=re.I)
        condition = re.sub(r"\bAND\b", "and", condition)
        condition = re.sub(r"\bOR\b", "or", condition)
        text += f" and {condition}"
    return text


def _filters(mapping: Mapping, t: Table) -> list[tuple[str, str | None, str]]:
    """The filters of a query's WHERE: (the name, the join it is reached by when it reads a joined table, the condition). Pure's mapping has one filter."""
    rel = t.relation
    assert rel is not None
    if not rel.where:
        return []
    tables_read = [{n[2] for n in _columns_of(w)} for w in rel.where]
    joined = [x for x in tables_read if x - {rel.base}]
    if joined:
        only = {tb for x in joined for tb in x - {rel.base}}
        if len(only) != 1 or len(joined) != len(tables_read):
            raise Unsupported("a WHERE that reads a joined table and other tables")
        join = next(j for j in mapping.joins if j.name == t.query and j.target_table in only)
        return [(f"{t.query}_filter", join.join_name, " and ".join(_db_text(w) for w in rel.where))]
    return [(f"{t.query}_filter", None, " and ".join(_db_text(w) for w in rel.where))]


def _columns_of(node) -> list[tuple]:
    found: list[tuple] = []
    _walk(node, lambda n: found.append(n) or n if isinstance(n, tuple) and n and n[0] == "col" else n)
    return found


def _hops(mapping: Mapping, name: str, set_id: str | None = None, target_set: str | None = None) -> str:
    """The joins of an association, for the set that it starts from: those the association names for the set, or all of its joins when it names none."""
    named = [j for j in mapping.joins if j.name == name and j.set_id == set_id and j.target_set == target_set]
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


def _embedded(prop: str, columns: list[Column], depth: int, table: Table, indent: str, owner: str, navigations: dict, one_way: list, mapping: Mapping, otherwise: dict[str, str] | None = None, path: str = "") -> str:
    """The mapping of a property that has no table of its own: ``firm ( legalName: [DB]t.c, address ( name: [DB]t.c ) )``. A property of it that reaches
    another class (``country``) is read through the joins of its association, which the mapping says are embedded in it."""
    inner = []
    for leaf in [c for c in columns if len(c.prop.split(".")) == depth + 2]:
        leaf_id = leaf.prop.split(".")[-1]
        if leaf_id in navigations.get(owner, {}):
            reached = next((a for a in one_way if a.source_prop.id == leaf_id and a.source == owner), None)
            if reached is None or not _hops(mapping, reached.name):
                raise Unsupported(f"the property {leaf_id} of an embedded object that reaches another class, with no joins")
            inner.append(f"{indent}  {leaf_id}: [spec::DB]{_hops(mapping, reached.name)}")
            continue
        inner.append(f"{indent}  {leaf.prop.split('.')[-1]}: {leaf.literal or f'[spec::DB]{table.schema}.{table.name}.{_q(leaf.name)}'}")
    for nxt in dict.fromkeys(c.prop.split(".")[depth + 1] for c in columns if len(c.prop.split(".")) > depth + 2):
        inner.append(_embedded(nxt, [c for c in columns if len(c.prop.split(".")) > depth + 2 and c.prop.split(".")[depth + 1] == nxt], depth + 1, table, indent + "  ",
                               navigations[owner][nxt].target, navigations, one_way, mapping, otherwise, f"{path or prop}.{nxt}"))
    rest = f" Otherwise ({otherwise[path or prop]})" if otherwise and (path or prop) in otherwise else ""
    return f"{indent}{prop}\n{indent}(\n" + ",\n".join(inner) + f"\n{indent}){rest}"



# --- the SQL of a query, as Pure's mapping says it -------------------------------------------------------------------------------------------
# A class mapped to a query is mapped as Pure maps a class to a table: ``~distinct``, ``~groupBy``, ``~filter`` (through a join, when the WHERE reads a
# joined table), and for each property a function of the columns (``concat``, ``case``, ``sum``...). A query that reads another query or a subquery is
# written into it, as the SQL would give its columns.

_SQL_TOKEN = re.compile(r"\s*(?:('(?:[^']|'')*')|(\d+\.\d+|\d+)|(\|\||<>|>=|<=|[=<>+\-*/(),.])|([A-Za-z_]\w*))")


def _sql_tokens(text: str) -> list[str]:
    tokens, at = [], 0
    while at < len(text.rstrip()):
        m = _SQL_TOKEN.match(text, at)
        if m is None:
            raise Unsupported(f"the SQL {text[at:at + 20]!r}")
        tokens.append(m.group(0).strip())
        at = m.end()
    return tokens


class _SqlParser:
    """A recursive-descent parser of the SELECTs that the queries of a mapping are: an expression is a tuple whose first item says what it is."""

    def __init__(self, text: str) -> None:
        self.t, self.i = _sql_tokens(text), 0

    def peek(self, n: int = 0) -> str:
        return self.t[self.i + n].upper() if self.i + n < len(self.t) else ""

    def take(self, expected: str | None = None) -> str:
        token = self.t[self.i]
        if expected is not None and token.upper() != expected:
            raise Unsupported(f"the SQL expects {expected} and has {token}")
        self.i += 1
        return token

    def accept(self, *words: str) -> bool:
        if self.peek() in words:
            self.i += 1
            return True
        return False

    def select(self) -> dict:
        self.take("SELECT")
        distinct = self.accept("DISTINCT")
        items = []
        while True:
            e = self.expression()
            alias = self.take() if self.accept("AS") else None
            items.append((e, alias))
            if not self.accept(","):
                break
        self.take("FROM")
        source = self.source()
        joins = []
        while self.peek() in ("INNER", "JOIN"):
            self.accept("INNER")
            self.take("JOIN")
            other = self.source()
            self.take("ON")
            joins.append((other, self.expression()))
        where = self.expression() if self.accept("WHERE") else None
        group = []
        if self.accept("GROUP"):
            self.take("BY")
            group.append(self.expression())
            while self.accept(","):
                group.append(self.expression())
        return {"distinct": distinct, "items": items, "source": source, "joins": joins, "where": where, "group": group}

    def source(self) -> tuple:
        if self.accept("("):
            inner = self.select()
            self.take(")")
            self.accept("AS")
            return ("sub", inner, self.take())
        name = self.take()
        alias = name
        if self.peek() not in ("", "INNER", "JOIN", "ON", "WHERE", "GROUP", ")") and self.peek() != ",":
            self.accept("AS")
            alias = self.take()
        return ("name", name, alias)

    def expression(self):
        return self.disjunction()

    def disjunction(self):
        left = self.conjunction()
        while self.accept("OR"):
            left = ("or", left, self.conjunction())
        return left

    def conjunction(self):
        left = self.negation()
        while self.accept("AND"):
            left = ("and", left, self.negation())
        return left

    def negation(self):
        return ("not", self.negation()) if self.accept("NOT") else self.comparison()

    def comparison(self):
        left = self.concatenation()
        if self.accept("IS"):
            negated = self.accept("NOT")
            self.take("NULL")
            return ("isnull", left, negated)
        negated = self.peek() == "NOT" and self.peek(1) == "IN"
        if negated:
            self.i += 1
        if self.accept("IN"):
            self.take("(")
            values = [self.expression()]
            while self.accept(","):
                values.append(self.expression())
            self.take(")")
            return ("not", ("in", left, values)) if negated else ("in", left, values)
        if self.peek() in ("=", "<>", "<", ">", "<=", ">="):
            return ("cmp", self.take(), left, self.concatenation())
        return left

    def concatenation(self):
        left = self.additive()
        while self.accept("||"):
            left = ("fn", "concat", [left, self.additive()])
        return left

    def additive(self):
        left = self.multiplicative()
        while self.peek() in ("+", "-"):
            left = ("arith", self.take(), left, self.multiplicative())
        return left

    def multiplicative(self):
        left = self.unary()
        while self.peek() in ("*", "/"):
            left = ("arith", self.take(), left, self.unary())
        return left

    def unary(self):
        if self.accept("-"):
            inner = self.unary()
            return ("lit", "-" + inner[1]) if inner[0] == "lit" else ("arith", "-", ("lit", "0"), inner)
        return self.primary()

    def primary(self):
        token = self.take()
        upper = token.upper()
        if token.startswith("'") or re.fullmatch(r"\d+(\.\d+)?", token):
            return ("lit", token)
        if upper in ("TRUE", "FALSE"):
            return ("lit", upper.lower())
        if upper == "CASE":
            whens = []
            while self.accept("WHEN"):
                condition = self.expression()
                self.take("THEN")
                whens.append((condition, self.expression()))
            other = self.expression() if self.accept("ELSE") else None
            self.take("END")
            return ("case", whens, other)
        if token == "(":
            inner = self.expression()
            self.take(")")
            return inner
        if self.peek() == "(":
            self.take("(")
            if self.accept("*"):
                self.take(")")
                return ("fn", upper.lower(), [("star",)])
            distinct = self.accept("DISTINCT")
            args = [] if self.peek() == ")" else [self.expression()]
            while self.accept(","):
                args.append(self.expression())
            self.take(")")
            return ("fn", upper.lower(), args, distinct) if distinct else ("fn", upper.lower(), args)
        if self.peek() == ".":
            self.take(".")
            return ("ref", token, self.take())
        return ("ref", None, token)


@dataclass
class Relation:
    """What a query gives: each output column as an expression of the columns of the tables, and what the rows are cut and grouped by."""
    base: str
    schema: str
    defs: dict[str, tuple] = field(default_factory=dict)
    distinct: bool = False
    group: list = field(default_factory=list)
    where: list = field(default_factory=list)  # conditions (each over one table)
    joined: dict[str, tuple] = field(default_factory=dict)  # a table joined in: its name -> (the condition of the join, the schema)


def _walk(node, change):
    """The expression with ``change`` applied to each of its parts, from the leaves up."""
    if not isinstance(node, tuple):
        return node
    if node and node[0] == "case":
        return change(("case", [(_walk(c, change), _walk(v, change)) for c, v in node[1]], _walk(node[2], change) if node[2] is not None else None))
    if node and node[0] == "in":
        return change(("in", _walk(node[1], change), [_walk(v, change) for v in node[2]]))
    if node and node[0] == "fn":
        return change(("fn", node[1], [_walk(a, change) for a in node[2]], *node[3:]))
    if node and node[0] in ("and", "or"):
        return change((node[0], _walk(node[1], change), _walk(node[2], change)))
    if node and node[0] in ("cmp", "arith"):
        return change((node[0], node[1], _walk(node[2], change), _walk(node[3], change)))
    if node and node[0] == "not":
        return change(("not", _walk(node[1], change)))
    if node and node[0] == "isnull":
        return change(("isnull", _walk(node[1], change), node[2]))
    return change(node)


def _conjuncts(node) -> list:
    return _conjuncts(node[1]) + _conjuncts(node[2]) if node is not None and node[0] == "and" else [] if node is None else [node]


def _relation(select: dict, others: dict[str, Relation], tables: dict[str, Table]) -> Relation:
    """The relation that a SELECT gives, over the tables and the queries (by name) that it reads."""
    sources: dict[str, tuple] = {}

    def add(source: tuple) -> None:
        if source[0] == "sub":
            sources[source[2]] = ("rel", _relation(source[1], others, tables))
        elif source[1] in others:
            sources[source[2]] = ("rel", others[source[1]])
        elif source[1] in tables:
            sources[source[2]] = ("table", tables[source[1]])
        else:
            raise Unsupported(f"the SQL reads {source[1]}, which is not a table or a query")

    add(select["source"])
    for other, _ in select["joins"]:
        add(other)

    def resolve(node):
        if node[0] == "star":  # COUNT(*): the key of the table that the rows are of, which is never missing
            kind, what = next(iter(sources.values()))
            if kind == "table":
                column = next((c for c in what.columns if c.key), what.columns[0])
                return ("col", what.schema, what.name, column.name)
            return ("col", what.schema, what.base, next(iter(what.defs.values()))[3])
        if node[0] != "ref":
            return node
        _, alias, name = node
        for key, (kind, what) in sources.items():
            if alias not in (None, key):
                continue
            if kind == "table" and any(c.name == name for c in what.columns):
                return ("col", what.schema, what.name, name)
            if kind == "rel" and name in what.defs:
                return what.defs[name]
        raise Unsupported(f"the SQL reads the column {name}, which no table or query it reads has")

    first_kind, first = sources[select["source"][2] if select["source"][0] == "sub" else select["source"][2]]
    base = first.base if first_kind == "rel" else first.name
    schema = first.schema
    rel = Relation(base, schema, distinct=select["distinct"] or (first_kind == "rel" and first.distinct),
                   group=list(first.group) if first_kind == "rel" else [], where=list(first.where) if first_kind == "rel" else [],
                   joined=dict(first.joined) if first_kind == "rel" else {})
    for other, condition in select["joins"]:
        kind, what = sources[other[2]]
        if kind != "table":
            raise Unsupported("a join of a query")
        rel.joined[what.name] = (_walk(condition, resolve), what.schema)
    if select["where"] is not None:
        rel.where += [_walk(c, resolve) for c in _conjuncts(select["where"])]
    if select["group"]:
        rel.group = [_walk(g, resolve) for g in select["group"]]
    for expr, alias in select["items"]:
        resolved = _walk(expr, resolve)
        name = alias or (expr[2] if expr[0] == "ref" else None)
        if name is None:
            raise Unsupported("a column of a query with no name")
        rel.defs[name] = resolved
    return rel


_DYNA_COMPARE = {"=": "equal", "<>": "notEqual", "<": "lessThan", ">": "greaterThan", "<=": "lessThanEqual", ">=": "greaterThanEqual"}
_DYNA_ARITH = {"+": "plus", "-": "minus", "*": "times", "/": "divide"}
_DYNA_FN = {"upper": "toUpper", "lower": "toLower", "trim": "trim", "concat": "concat", "count": "count", "sum": "sum", "min": "min", "max": "max", "avg": "average"}


def _dyna(node, key: str | None) -> str:
    """The expression as a property of a class mapping says it: Pure's functions of the columns (``[spec::DB]schema.table.column``)."""
    kind = node[0]
    if kind == "col":
        return f"[spec::DB]{node[1]}.{node[2]}.{_q(node[3])}"
    if kind == "lit":
        return node[1]
    if kind == "star":
        return f"[spec::DB]{key}"
    if kind == "fn":
        name, args = node[1], [_dyna(a, key) for a in node[2]]
        if name not in _DYNA_FN:
            raise Unsupported(f"the SQL function {name}")
        if len(node) > 3 and node[3]:
            return f"{_DYNA_FN[name]}(distinct({', '.join(args)}))"
        return f"{_DYNA_FN[name]}({', '.join(args)})"
    if kind == "arith":
        return f"{_DYNA_ARITH[node[1]]}({_dyna(node[2], key)}, {_dyna(node[3], key)})"
    if kind == "cmp":
        return f"{_DYNA_COMPARE[node[1]]}({_dyna(node[2], key)}, {_dyna(node[3], key)})"
    if kind in ("and", "or"):
        return f"{kind}({_dyna(node[1], key)}, {_dyna(node[2], key)})"
    if kind == "not":
        return f"not({_dyna(node[1], key)})"
    if kind == "in":
        return f"in({_dyna(node[1], key)}, [{', '.join(_dyna(v, key) for v in node[2])}])"
    if kind == "isnull":
        return f"{'isNotNull' if node[2] else 'isNull'}({_dyna(node[1], key)})"
    if kind == "case":
        whens, other = node[1], node[2]
        text = _dyna(other, key) if other is not None else "[]"
        for condition, value in reversed(whens):
            text = f"case({_dyna(condition, key)}, {_dyna(value, key)}, {text})"
        return text
    raise Unsupported(f"the SQL {kind}")


def _db_text(node) -> str:
    """The expression as a filter or a join of the database says it: ``org.people.age > 30 and org.people.firm_id is not null``."""
    kind = node[0]
    if kind == "col":
        return f"{node[1]}.{node[2]}.{_q(node[3])}"
    if kind == "lit":
        return node[1]
    if kind == "cmp":
        return f"({_db_text(node[2])} {'<>' if node[1] == '<>' else node[1]} {_db_text(node[3])})"
    if kind in ("and", "or"):
        return f"({_db_text(node[1])} {kind} {_db_text(node[2])})"
    if kind == "not":
        return f"not({_db_text(node[1])})"
    if kind == "in":
        return f"in({_db_text(node[1])}, [{', '.join(_db_text(v) for v in node[2])}])"
    if kind == "isnull":
        return f"{_db_text(node[1])} is {'not ' if node[2] else ''}null"
    raise Unsupported(f"the SQL {kind} in a filter")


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
    alt: "Col | None" = None  # an aggregate of a to-many navigation is a value of each row; this is what it is when the query is grouped (the aggregate of the group)
    row_expr: str | None = None  # the expression of each row that a grouped column replaced
    type: str | None = None  # "date" or "datetime", for a column that is one: text compared with it is written as a date (``Translator.as_temporal``)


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
class WinAgg:
    """An aggregate of a column of a relation, over a window of its rows (``r.price.max().over(partition_by=[r.account])``)."""
    agg: "Agg"
    partition: list[str]
    order: list[tuple[str, bool]]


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
    row_exprs: list[str | None] = field(default_factory=list)  # the expression of each row that a grouped column stands for (a having reads it)
    projection: tuple[str, str] | None = None  # (what is before the project, the columns it gives) while the relation is only that project: a sort may add a column to it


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


_TEMPORAL = {"Date": "date", "DateTime": "datetime"}  # the types of the model that are a date or a datetime
_DATE_RESULTS = {"first_day_of_week", "first_day_of_month", "first_day_of_quarter", "first_day_of_year", "date"}  # the functions that give a date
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
          "power": ("pow", 1, "value"), "strip": ("trim", 0, "value"), "replace": ("replace", 2, "value"), "regex_fullmatch": ("matches", 1, "condition"),
          "year": ("year", 0, "value"), "month": ("monthNumber", 0, "value"), "day": ("dayOfMonth", 0, "value"), "mod": ("mod", 1, "value"), "first_day_of_week": ("firstDayOfWeek", 0, "value"),
          "cos": ("cos", 0, "value"), "tan": ("tan", 0, "value"), "asin": ("asin", 0, "value"), "acos": ("acos", 0, "value"), "atan": ("atan", 0, "value"), "exp": ("exp", 0, "value"),
          "hour": ("hour", 0, "value"), "minute": ("minute", 0, "value"), "second": ("second", 0, "value"), "microsecond": ("microsecond", 0, "value"),
          "week_of_year": ("weekOfYear", 0, "value"), "day_of_year": ("dayOfYear", 0, "value"), "first_day_of_month": ("firstDayOfMonth", 0, "value"),
          "first_day_of_quarter": ("firstDayOfQuarter", 0, "value"), "first_day_of_year": ("firstDayOfYear", 0, "value"),
          "day_of_week": ("dayOfWeekNumber", 0, "value"), "log": ("log", 0, "value"), "date": ("datePart", 0, "value"), "most_recent_day_of_week": ("mostRecentDayOfWeek", 1, "value"), "previous_day_of_week": ("previousDayOfWeek", 1, "value"),
          "lstrip": ("ltrim", 0, "value"), "rstrip": ("rtrim", 0, "value"), "repeat": ("repeatString", 1, "value")}
_DURATIONS = {"diff_years": "YEARS", "diff_months": "MONTHS", "diff_days": "DAYS", "diff_weeks": "WEEKS", "diff_hours": "HOURS", "diff_minutes": "MINUTES", "diff_seconds": "SECONDS"}
_UNITS = {"microseconds": "MICROSECONDS", "milliseconds": "MILLISECONDS", "days": "DAYS", "hours": "HOURS", "months": "MONTHS", "years": "YEARS", "minutes": "MINUTES", "seconds": "SECONDS", "weeks": "WEEKS"}
_ADDS = {f"{sign}_{unit}": pure for unit, pure in _UNITS.items() for sign in ("add", "subtract")}
_STRING_TESTS = {"starts_with": "startsWith", "ends_with": "endsWith", "contains": "contains"}


class Translator:
    def __init__(self, props: dict[str, Prop], class_name: str, classes: dict[str, dict[str, Prop]], temporal: str = "", headers: list[str] | None = None):
        self.root = class_name
        self.headers = headers or []  # the names of the columns of the spec's result: Pure's project has to be given a name for each column, and the spec says it
        self.date = ""
        self.grouping = False  # the query is grouped by a later group_by: an aggregate of a to-many navigation reduces the group, not each row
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
                if start is not None and start < 0:
                    if stop is not None:
                        raise Unsupported("a cut of text from a negative start to an end: Pure's substring has no index from the end")
                    return Col("Right " + (on.label or on.name), f"{on.expr}->right({-start})")  # the last characters: Pure's own right
                if start in (None, 0) and stop is not None and stop >= 0:
                    return Col("Left " + (on.label or on.name), f"{on.expr}->left({stop})")  # the first characters: Pure's own left
                if stop is not None and stop < 0:
                    raise Unsupported("a cut of text to a negative end: Pure's substring has no index from the end")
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

    @staticmethod
    def as_temporal(col, value):
        """A date or a datetime that the query gives as text, compared with a column that is a date or a datetime, as the date it says.

        The finder accepts ``start_date() > "2020-02-29"`` for convenience, and reads the text as the type of the column. Pure compares a Date with a Date
        only (it finds no ``greaterThan(StrictDate, String)``), and PostgreSQL has no ``date = text``; so the text is written as the date literal of Pure
        (``%2020-02-29``). A date written for a datetime column is the start of that day. Any other value is left as it is: the finder refuses a day or a time that does not exist, a
        fraction of more than six digits and a time on a date column, and the specs that expect those errors are translated as they are written."""
        if not (isinstance(col, Col) and col.type and isinstance(value, str)):
            return value
        try:
            if re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
                day = datetime.date.fromisoformat(value)
                return Literal("date", value) if col.type == "date" else Literal("datetime", f"{day}T00:00:00")
            if col.type == "datetime" and re.fullmatch(r"\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(\.\d{1,6})?", value):
                datetime.datetime.strptime(value.replace("T", " "), "%Y-%m-%d %H:%M:%S.%f" if "." in value else "%Y-%m-%d %H:%M:%S")
                return Literal("datetime", value.replace(" ", "T"))
        except ValueError:
            pass  # a day or a time that does not exist: the finder refuses it, and so the spec is translated as it is written
        return value

    @staticmethod
    def as_temporal_all(col, values: list) -> list:
        """The values of ``is_in``, each as ``as_temporal`` says; the list as it is written when one of them is not a date, which the finder refuses as a whole."""
        found = [Translator.as_temporal(col, v) for v in values]
        return values if any(isinstance(v, str) for v in found if isinstance(col, Col) and col.type) else found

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
        if op in _COMPARE:
            lhs, rhs = self.as_temporal(rhs, lhs), self.as_temporal(lhs, rhs)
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
        if op in _ARITHMETIC and isinstance(lhs, Col) != isinstance(rhs, Col):
            many, other = (lhs, rhs) if isinstance(lhs, Col) and lhs.many else (rhs, lhs)
            if isinstance(many, Col) and many.many and not (isinstance(other, Col) and (other.agg or other.window)):
                # a value of each row that a to-many navigation reaches: the operator is applied to each of them
                o = self.operand_text(other)
                body = f"$v {_ARITHMETIC[op]} {o}" if many is lhs else f"{o} {_ARITHMETIC[op]} $v"
                return Col("Expression", f"{many.expr}->map(v|{body})", many=True)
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
        name = fn["name"]
        previous = self.grouping
        self.grouping = previous or name in ("group_by", "having")
        try:
            on = self.value(fn["on"])
            args = [self.value(a) for a in node["args"]]
        finally:
            self.grouping = previous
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
        if isinstance(on, Agg) and name == "over" and not args and set(kwargs) <= {"partition_by", "order_by"} and not on.text:
            partition = [c.expr.rsplit(".", 1)[-1] for c in self.cols(kwargs.get("partition_by"))]
            order = [(o.expr.expr.rsplit(".", 1)[-1], o.descending) for o in self.sorts(kwargs.get("order_by"))]
            return WinAgg(on, partition, order)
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

    def windowed_groups(self, cols: list[Col], names: list[str], args) -> Rel:
        """Windows over the groups: the aggregates are reduced first, then an ``extend`` reads the columns they gave. A window can only read a column the
        result has: one over an aggregate that the query does not give is not said (it would be a hidden column)."""
        plain = [(n, c) for n, c in zip(names, cols) if not c.window]
        index = {}
        for n, c in plain:
            index.setdefault((c.expr, c.agg), n)
            if c.agg:
                index.setdefault((f"«{c.agg}|{c.expr}»", None), n)  # an aggregate a window reads is a mark in its expression

        def name_of(col: Col) -> str:
            found = index.get((col.expr, col.agg))
            if found is None:
                raise Unsupported("a window over an aggregate that the result does not give")
            return found

        rel = self.finder_call("find_all", [[c for c in cols if not c.window], *args[1:]])
        pure = rel.pure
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
                column = f"{_quote(n)}: {{p, w, r|{w.function.replace('{col}', _quote(name_of(w.operand)) if '{col}' in w.function else '')}}}"
            pure += f"->extend(over({', '.join(over)}), ~{column})"
        return Rel(pure, names, props=[c.prop if not c.window else None for c in cols], grouped=True)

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
            cols = [dataclasses.replace(c.alt, row_expr=c.expr) if self.grouping and isinstance(c, Col) and c.alt is not None else c for c in cols]
            cols = [self.reduced(c) if isinstance(c, Col) else c for c in cols]
            if not all(isinstance(c, Col) for c in cols):
                raise Unsupported("a column that is not a column")
            if any(not c.agg and "«" in c.expr for c in cols):
                raise Unsupported("an aggregate inside an expression that no reduce can say")  # a function of aggregates of different columns: one reduce reads one column
            names, seen = [], {}
            for c in cols:
                seen[c.name] = seen.get(c.name, 0) + 1
                names.append(c.name if seen[c.name] == 1 else f"{c.name}_{seen[c.name]}")
            if len(self.headers) == len(names):
                names = list(self.headers)  # the columns are named as the spec's result names them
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
                    return self.windowed_groups(cols, names, args)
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
                return Rel(pure, names, props=[None if c.agg else c.prop for c in cols], grouped=True, sources=sources, row_exprs=[c.row_expr for c in cols])
            return Rel(base, names, props=[c.prop for c in cols], sources=sources, projection=(f"spec::{self.class_name}.{date}{where}", specs))
        if name == "count" and not args:
            return Col("Count", "1", agg="count")
        prop = self.props.get(_canonical(name))
        if prop is None:
            raise Unsupported(f"the finder method {name}")
        if prop.target:
            return self.nav_call(Nav(self.root, [], "$x"), name, args, kwargs)
        return Col(prop.display, f"$x.{prop.id}", prop=prop.id, type=_TEMPORAL.get(prop.type))

    def version_range(self, name: str, dates: list) -> str:
        """The versions of a class in a range of dates, which Pure reads with ``allVersionsInRange``: it is of one axis, and takes both ends."""
        if len(dates) != 3:
            raise Unsupported(f"{name} with {len(dates)} dates")
        first, last, other = dates
        if self.temporal == "bi" or other is not None:
            raise Unsupported("a range of a bitemporal class: Pure has only allVersionsInRange, of one axis, and Legend refuses it for a bitemporal class (is not supported)")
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
        given = [kwargs.pop(k) for k in ("processing_date", "business_date") if k in kwargs]
        dates = [self.pure_date(value) for value in given if value is not None]  # a date of None is no date: the navigation is written with none
        if prop.target and dates:  # a milestoned property is given the date of the step
            expr += f"({', '.join(dates)})"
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
        return Col(" ".join(path), expr if not expr.startswith("$x.") or not nav.plain else expr, prop=ids if nav.plain and nav.expr.startswith("$x") else None, many=many,
                   type=_TEMPORAL.get(prop.type))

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
            col = Col(col.name, f"«{col.agg}|{col.expr}»", label=col.label or col.name, type=col.type)
        if col.many and name in _AGGREGATES and not args and not kwargs:
            # an aggregate of the rows that a to-many navigation reaches is a value of each row, and when a group_by follows it is the aggregate of the group
            grouped = self.column_call(dataclasses.replace(col, many=False), name, args, kwargs)
            return Col(f"{name.title()} {col.name}", f"{col.expr}->{_AGGREGATES[name]}()", many=False, alt=grouped if isinstance(grouped, Col) else None)
        if col.many and name == "join" and len(args) == 1 and set(kwargs) <= {"order_by"}:
            # the join of the values of a to-many navigation, of each row. The values are put in order first, when the finder says so: Pure sorts a collection
            # of values (``sort()``, and ``reverse()`` for a descending order); an order by another column is not said
            text = col.expr
            orders = self.sorts(kwargs.get("order_by"))
            if len(orders) > 1 or any(o.expr.expr != col.expr for o in orders):
                raise Unsupported("a join of the values of a to-many navigation, in the order of another column")
            if orders:
                text += "->sort()" + ("->reverse()" if orders[0].descending else "")
            return Col("Expression", f"{text}->joinStrings({self.arg(args[0])})", many=False)
        if name in _STATISTICS and self.row_expression(col) and set(kwargs) <= {"ddof"} and not args:
            if kwargs.get("ddof", 1) not in (0, 1):
                raise Unsupported("a ddof other than 0 or 1: Pure has the standard deviation and the variance of a population (ddof 0) and of a sample (ddof 1) only")
            sample = kwargs.get("ddof", 1) == 1
            fn = _STATISTICS[name] + ("Sample" if sample else "Population")
            return Col(f"{name.replace('_', ' ').title()} {col.label or col.name}", col.expr, agg=fn)
        if name in ("quantile", "percentile") and self.row_expression(col) and len(args) == 1:
            if name == "quantile" and kwargs.get("method", "linear") not in ("linear", "inverted_cdf"):
                raise Unsupported("a quantile method other than linear and inverted_cdf: Pure's percentile is continuous (interpolating) or discontinuous (a value in the data), and has no other method")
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
        if name == "join" and len(args) == 1 and set(kwargs) <= {"order_by"} and col.expr.startswith("$") and not col.expr.startswith("$x."):
            # the values of a group, joined: put in the order of the column first, when the finder says so (a collection of values is sorted by Pure's sort)
            orders = self.sorts(kwargs.get("order_by"))
            if len(orders) > 1 or any(o.expr.expr != col.expr for o in orders):
                raise Unsupported("a join of the values of a group, in the order of another column")
            var = re.match(r"\$(\w+)\.", col.expr)
            sort = "" if not orders else "->sort()" + ("->reverse()" if orders[0].descending else "")
            return Agg(var.group(1) if var else "r", col.expr, "", f"$y{sort}->joinStrings({self.arg(args[0])})")
        if name in ("ascending", "descending") and "nulls" in kwargs:
            raise Unsupported("Pure's sort has no placement of the missing values (nulls first or last)")
        if kwargs:
            raise Unsupported(f"the keywords of {name}")
        if name == "alias":
            return dataclasses.replace(col, name=args[0], alt=dataclasses.replace(col.alt, name=args[0]) if col.alt else None)  # the same column, under another name
        if name in ("eq", "ne"):
            return Col("Expression", f"({col.expr} {'==' if name == 'eq' else '!='} {self.arg(self.as_temporal(col, args[0]))})", "condition")
        if name in ("and_", "or_"):
            return Col("Expression", f"({col.expr} {'&&' if name == 'and_' else '||'} {self.arg(args[0])})", "condition")
        if name == "regex_search":
            raise Unsupported("a regex search: Pure's matches needs the whole text to match, and it has no function that finds a pattern in a part of it")
        if name in _STRING_FUNCTIONS and not args:
            return Col(f"{name.replace('_', ' ').title()} {col.label or col.name}", f"{col.expr}->{_STRING_FUNCTIONS[name]}()")
        if name in _STRING_TESTS:
            return Col("Expression", f"{col.expr}->{_STRING_TESTS[name]}({self.arg(args[0])})", "condition")
        if name in ("all", "any") and not args and self.row_expression(col):
            return Col(f"{name.title()} {col.label or col.name}", col.expr, agg="forAll(v|$v" if name == "all" else "exists(v|$v")
        if name in _FINDER_AGGREGATES and not args and self.row_expression(col):
            return Col(f"{name.replace('_', ' ').title()} {col.label or col.name}", col.expr, agg=_FINDER_AGGREGATES[name],
                       type=col.type if name in ("min", "max") else None)
        if name == "round" and not args:
            return Col(f"Round {col.label or col.name}", f"{col.expr}->round()")
        if name in _CALLS and (len(args) == _CALLS[name][1]):
            return Col(f"{name.replace('_', ' ').title()} {col.label or col.name}",
                       f"{col.expr}->{_CALLS[name][0]}({', '.join(self.arg(a) for a in args)})", _CALLS[name][2], type="date" if name in _DATE_RESULTS else None)
        if name in ("is_true", "is_false") and not args:
            return Col("Expression", f"({col.expr} == {'true' if name == 'is_true' else 'false'})", "condition")
        if name == "day_of_week_name" and not args:
            return Col(f"Day Of Week Name {col.label or col.name}", f"{col.expr}->dayOfWeek()->toString()")
        if name == "is_not_none" and not args:
            return Col("Expression", f"{col.expr}->isNotEmpty()", "condition")
        if name == "substring" and len(args) == 1:
            return Col(f"Substring {col.label or col.name}", f"{col.expr}->substring({self.arg(args[0])})")
        if name == "substring" and len(args) == 2:  # the finder's second argument is a length, and Pure's is the end
            start, length = args
            end = str(start + length) if isinstance(start, int) and isinstance(length, int) else f"({self.arg(start)} + {self.arg(length)})"
            return Col(f"Substring {col.label or col.name}", f"{col.expr}->substring({self.arg(start)}, {end})")
        if name == "is_none" and not args:
            return Col("Expression", f"{col.expr}->isEmpty()", "condition")
        if name == "is_not_in" and len(args) == 1 and isinstance(args[0], list):
            return Col("Expression", f"!({col.expr}->in([{', '.join(self.arg(a) for a in self.as_temporal_all(col, args[0]))}]))", "condition")
        if name == "atan2" and len(args) == 1:
            return Col(f"Atan2 {col.label or col.name}", f"atan2({col.expr}, {self.arg(args[0])})")
        if name == "fill_null" and len(args) == 1:
            return Col(f"Fill Null {col.label or col.name}", f"if({col.expr}->isEmpty(), |{self.arg(args[0])}, |{col.expr})")
        if name == "right" and len(args) == 1:
            return Col(f"Right {col.label or col.name}", f"{col.expr}->right({self.arg(args[0])})")  # Pure's own right, as the finder's
        if name == "left" and len(args) == 1:
            return Col(f"Left {col.label or col.name}", f"{col.expr}->left({self.arg(args[0])})")  # Pure's own left, as the finder's
        if name in _DURATIONS and len(args) == 1:
            unit = _DURATIONS[name]
            return Col(f"{name.replace('_', ' ').title()} {col.label or col.name}", f"dateDiff({col.expr}, {self.arg(args[0])}, DurationUnit.{unit})")
        if name in _ADDS and len(args) == 1:
            amount = f"-{self.arg(args[0])}" if name.startswith("subtract") else self.arg(args[0])
            return Col(f"{name.replace('_', ' ').title()} {col.label or col.name}", f"{col.expr}->adjust({amount}, DurationUnit.{_ADDS[name]})", type=col.type)
        if name in ("all", "any") and not args and col.kind == "condition" and "$" in col.expr and "$x." not in col.expr:
            var = re.search(r"\$(\w+)\.", col.expr)  # the booleans of a group: all of them are true, or one is
            return Agg(var.group(1) if var else "r", col.expr, "", f"$y->{'forAll' if name == 'all' else 'exists'}(v|$v)")
        if name == "count_distinct" and not args and col.expr.startswith("$") and not col.expr.startswith("$x."):
            var = re.match(r"\$(\w+)\.", col.expr)
            return Agg(var.group(1) if var else "r", col.expr, "", "$y->distinct()->count()")
        if name in _AGGREGATES and not args and col.expr.startswith("$") and not col.expr.startswith("$x."):
            var = re.match(r"\$(\w+)\.", col.expr)
            return Agg(var.group(1) if var else "r", col.expr, _AGGREGATES[name])
        if name in ("ascending", "descending"):
            return Sorted(col, name == "descending")
        if name == "is_in":
            return Col("Expression", f"{col.expr}->in([{', '.join(self.arg(a) for a in self.as_temporal_all(col, args[0]))}])", "condition")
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
            pure = rel.pure
            for n, lam in kwargs.items():
                body = self.body(lam)
                if isinstance(body, WinAgg):  # an aggregate over a window: Pure's extend takes the window, then the column that maps a row and reduces the rows
                    over = []
                    if body.partition:
                        over.append(f"~[{', '.join(_quote(c) for c in body.partition)}]")
                    if body.order:
                        over.append(f"[{', '.join(('descending' if d else 'ascending') + '(~' + _quote(c) + ')' for c, d in body.order)}]")
                    mapped = body.agg.mapped.replace(f"${body.agg.var}.", "$r.")
                    window = f"over({', '.join(over)}), " if over else ""  # a window of the whole relation has no over: Pure's extend of an aggregate reduces every row
                    pure += f"->extend({window}~{_quote(n)}: {{p, w, r|{mapped}}} : y|$y->{body.agg.fn}())"
                else:
                    pure += f"->extend(~[{_quote(n)}: {lam.params[0]}|{self.arg(body)}])"
            return Rel(pure, [*rel.columns, *kwargs], rel.ordered, [*rel.props, *[None] * len(kwargs)])
        if name == "join" and len(args) == 2 and isinstance(args[0], Rel):
            kind = _JOINS.get(str(kwargs.get("how", "inner")))
            if kind is None:
                raise Unsupported(f"a join of the kind {kwargs.get('how')}")
            lam = args[1] if isinstance(args[1], Lam) else Lam(["a", "b"], {"kind": "literal", "value": args[1]})
            return Rel(f"{rel.pure}->join({args[0].pure}, JoinKind.{kind}, {{{', '.join(lam.params)}|{self.arg(self.body(lam))}}})",
                       rel.columns + args[0].columns, False, [])
        if name == "group_by" and not kwargs and rel.grouped and any(isinstance(a, Col) and a.agg for a in args):
            raise Unsupported("a group_by of an aggregate: Pure's groupBy takes columns, so the aggregate is not a key that can be written")
        if name == "group_by" and not kwargs and rel.grouped and all(isinstance(a, Col) for a in args):
            return rel  # the plain columns of the result are its keys: the group_by only says so
        if name == "group_by" and not kwargs:
            keys = []
            expanded = []
            for key in args:  # a lambda can give several keys: ``lambda r: [r.account, r.settled]``
                found = self.body(key) if isinstance(key, Lam) else key
                expanded += [(key, c) for c in found] if isinstance(found, list) else [(key, found)]
            for key, col in expanded:
                column = col.name if isinstance(col, Col) and (isinstance(key, Lam) and re.fullmatch(r"\$\w+\.\w+", col.expr) or col.name in rel.columns) else None
                if column is None and isinstance(col, Col) and not isinstance(key, Lam):
                    # a key that is an expression the result already has as a column (``group_by(date.year())`` for the column ``year``) is that column
                    column = next((n for n, (e, a) in zip(rel.columns, rel.sources) if e == col.expr and a is None), None)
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
            for column, row in zip(rel.columns, rel.row_exprs):
                if row:  # the count of each row's navigation that the group stands for is the column
                    condition = condition.replace(row, f"$x.{_quote(column)}")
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
            hidden: list[str] = []  # the columns that the query sorts by and does not give: Pure sorts by a column of the relation, so the project gives them too
            for s in args:
                if not isinstance(s, Sorted):
                    raise Unsupported("order_by of something that is not ascending or descending")
                # sorted as the query says, by the column it names
                column = next((n for n, p in zip(rel.columns, rel.props) if p is not None and p == s.expr.prop), None)
                column = column or next((n for n, (e, a) in zip(rel.columns, rel.sources) if a is not None and (e, a) == (s.expr.expr, s.expr.agg)), None)
                if column is None and rel.projection and s.expr.agg is None and "$x" in s.expr.expr:
                    column = f"_s{len(hidden)}"
                    hidden.append(f"{column}: x|{s.expr.expr}")
                keys.append(f"{'descending' if s.descending else 'ascending'}(~{_quote(column or s.expr.name)})")
            if hidden and rel.projection:
                before, specs = rel.projection
                chosen = ", ".join(_quote(n) for n in rel.columns)
                return Rel(f"{before}->project(~[{specs}, {', '.join(hidden)}])->sort([{', '.join(keys)}])->select(~[{chosen}])", rel.columns, True, rel.props, rel.grouped, rel.sources)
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
                result_file = group_dir / spec.get("result", "")  # an error spec has no file of rows
                headers = next(csv_module.reader(result_file.open(encoding="utf-8")), []) if "result" in spec and result_file.is_file() else []
                rel = Translator(props, class_name, classes, temporal, headers).value(spec["query"])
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
                         f"        LegendHarness.assertRows({_java_string(expected)}, LegendHarness.run({_java_string(model_resource)}, {_java_string(pure)}, {_java_string(sql_name)}), {str(ordered).lower()}, {str(bool(spec.get('approximate'))).lower()});\n    }}\n")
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
