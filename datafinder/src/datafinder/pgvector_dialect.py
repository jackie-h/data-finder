"""Postgres as the SQL we generate is written and read: with the vector functions of pgvector, which sqlglot's Postgres does not know all of. A distance
is ``COSINE_DISTANCE``, ``L2_DISTANCE`` or ``INNER_PRODUCT`` of a vector column and a ``VECTOR(n)``; they are read as sqlglot's own distance expressions, so that
each engine's dialect can write its own function for them, and written again as pgvector's."""
from sqlglot import exp
from sqlglot.dialects.postgres import Postgres
from sqlglot.generators.postgres import PostgresGenerator
from sqlglot.parsers.postgres import PostgresParser

from datafinder.view_ddl import ViewDdl


class PostgresViewDdl(ViewDdl):
    identify = True
    refresh_kinds = frozenset({"manual"})  # a refresh is REFRESH MATERIALIZED VIEW, run when it is wanted: PostgreSQL has no schedule of its own

    def create_materialized(self, name, select, refresh):
        # a materialized view of that name is dropped, and a plain view of that name is not (DROP MATERIALIZED VIEW refuses it): drop it first to change the kind
        return [f"DROP MATERIALIZED VIEW IF EXISTS {name}", f"CREATE MATERIALIZED VIEW {name} AS {select} WITH DATA"]

    def create(self, name, select, columns, comments):
        # not CREATE OR REPLACE VIEW: PostgreSQL replaces a view only when it keeps the columns it has (their names, order and types) and adds to the end,
        # and a view of the same name with other columns is an error ("cannot drop columns from view", "cannot change name of view column")
        return [f"DROP VIEW IF EXISTS {name}", f"CREATE VIEW {name} AS {select}"]


class PgVector(Postgres):
    VIEW_DDL = PostgresViewDdl

    class Parser(PostgresParser):
        FUNCTIONS = {**PostgresParser.FUNCTIONS,
                     "L2_DISTANCE": exp.EuclideanDistance.from_arg_list,
                     "INNER_PRODUCT": exp.DotProduct.from_arg_list}

    class Generator(PostgresGenerator):
        TRANSFORMS = {**PostgresGenerator.TRANSFORMS,
                      exp.EuclideanDistance: lambda self, e: self.func("L2_DISTANCE", e.this, e.expression),
                      exp.DotProduct: lambda self, e: self.func("INNER_PRODUCT", e.this, e.expression),
                      # PostgreSQL has ROUND(x, n) and the % operator for numeric, not for double precision: the value is cast to DECIMAL
                      exp.Round: lambda self, e: self.func("ROUND", exp.cast(e.this.copy(), "decimal") if e.args.get("decimals") is not None else e.this, e.args.get("decimals"))}

        def mod_sql(self, expression: exp.Mod) -> str:
            return self.binary(exp.Mod(this=exp.cast(expression.this.copy(), "decimal"), expression=expression.expression.copy()), "%")
