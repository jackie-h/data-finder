"""The SQL we generate (Postgres) is written the way each dialect spells it."""
from datafinder import sql_for_dialect


class TestSqlForDialect:

    MATCH = "SELECT a FROM t WHERE a ~ 'x'"
    TRUNC = "SELECT CAST(DATE_TRUNC('month', d) AS DATE) FROM t"

    def test_the_generated_postgres_sql_is_written_as_each_backend_spells_it(self):
        assert sql_for_dialect(self.MATCH, "postgres") == self.MATCH
        assert sql_for_dialect(self.MATCH, "duckdb") == "SELECT a FROM t WHERE REGEXP_MATCHES(a, 'x')"
        assert sql_for_dialect(self.MATCH, "snowflake") == "SELECT a FROM t WHERE REGEXP_LIKE(a, 'x')"
        assert sql_for_dialect("SELECT STRING_AGG(a, ',') FROM t", "duckdb") == "SELECT LISTAGG(a, ',') FROM t"

    def test_a_date_truncation_is_written_as_the_backend_spells_it(self):
        assert sql_for_dialect(self.TRUNC, "bigquery") == "SELECT CAST(TIMESTAMP_TRUNC(d, MONTH) AS DATE) FROM t"
        assert sql_for_dialect(self.TRUNC, "postgres") == "SELECT CAST(DATE_TRUNC('MONTH', d) AS DATE) FROM t"

    def test_an_interval_is_written_as_the_backend_spells_it(self):
        assert sql_for_dialect("SELECT d + INTERVAL '7' DAY FROM t", "postgres") == "SELECT d + INTERVAL '7 DAY' FROM t"
