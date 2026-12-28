"""Tests of postgres_dialect.py: the SQL we generate, written for PostgreSQL with pgvector. The distances themselves are specced in companies_specs (the
``cosine_distance_of_each_company`` and ``nearest_*`` specs), which the engines run."""
from datafinder import NoOperation, sql_for_dialect, build_query_specification, query_sql_to_string
from datafinder.typed_attributes import VectorAttribute
from datafinder_postgres.postgres_dialect import PgVector
from model.relational import Table

_OWNER = Table("companies", [])


def test_postgres_writes_the_vector_functions_of_pgvector_as_they_are():
    embedding = VectorAttribute("Embedding", "embedding", "VECTOR(3)", _OWNER)
    query = query_sql_to_string(build_query_specification(None, None, [embedding.cosine_distance([1, 0.5, 0]), embedding.l2_distance([1, 0.5, 0]), embedding.inner_product([1, 0.5, 0])],
                   _OWNER, NoOperation(), None, None, None))
    vector = "CAST(ARRAY[1.0, 0.5, 0.0] AS VECTOR(3))"
    postgres = sql_for_dialect(query, PgVector)
    assert f"COSINE_DISTANCE(t0.embedding, {vector})" in postgres
    assert f"L2_DISTANCE(t0.embedding, {vector})" in postgres and f"INNER_PRODUCT(t0.embedding, {vector})" in postgres
    assert "EUCLIDEAN_DISTANCE" not in postgres and "DOT_PRODUCT" not in postgres  # not sqlglot's own names for them
