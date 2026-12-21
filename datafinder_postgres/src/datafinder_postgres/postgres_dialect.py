"""PostgreSQL, with pgvector, as the SQL we generate is written for it: the vector functions of pgvector (``L2_DISTANCE`` and ``INNER_PRODUCT``, which sqlglot's
Postgres does not write), a view that is dropped and created, and the casts that PostgreSQL needs for ``ROUND`` and ``%`` of a double."""
from sqlglot import exp
from sqlglot.generators.postgres import PostgresGenerator

from datafinder.source_dialect import GeneratedSql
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


class PgVector(GeneratedSql):
    VIEW_DDL = PostgresViewDdl

    class Generator(PostgresGenerator):
        TRANSFORMS = {**PostgresGenerator.TRANSFORMS,
                      exp.EuclideanDistance: lambda self, e: self.func("L2_DISTANCE", e.this, e.expression),
                      exp.DotProduct: lambda self, e: self.func("INNER_PRODUCT", e.this, e.expression),
                      # PostgreSQL has ROUND(x, n) and the % operator for numeric, not for double precision: the value is cast to DECIMAL
                      exp.Round: lambda self, e: self.func("ROUND", exp.cast(e.this.copy(), "decimal") if e.args.get("decimals") is not None else e.this, e.args.get("decimals"))}

        def mod_sql(self, expression: exp.Mod) -> str:
            return self.binary(exp.Mod(this=exp.cast(expression.this.copy(), "decimal"), expression=expression.expression.copy()), "%")
