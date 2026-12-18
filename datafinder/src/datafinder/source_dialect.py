"""The SQL the generator writes, as it is read: Postgres SQL (ANSI where ANSI has the construct) with the vector functions of pgvector, which are the names the
generator gives a distance: ``COSINE_DISTANCE``, ``L2_DISTANCE`` or ``INNER_PRODUCT`` of a vector column and a ``VECTOR(n)``. They are read as sqlglot's own distance
expressions, so that each engine's dialect can write its own function for them. Writing it as PostgreSQL does is the work of ``datafinder_postgres``."""
from sqlglot import exp
from sqlglot.dialects.postgres import Postgres
from sqlglot.parsers.postgres import PostgresParser


class GeneratedSql(Postgres):
    class Parser(PostgresParser):
        FUNCTIONS = {**PostgresParser.FUNCTIONS,
                     "L2_DISTANCE": exp.EuclideanDistance.from_arg_list,
                     "INNER_PRODUCT": exp.DotProduct.from_arg_list}
