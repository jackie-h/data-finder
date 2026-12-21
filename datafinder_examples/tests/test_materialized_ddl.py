"""The DDL of a materialized view: what no spec shows. A spec (``a_materialized_view_is_read_like_a_view``) makes one and reads it on PostgreSQL and Oracle,
where the specs run; what is here is the DDL of a refresh (which no spec asks for), of Databricks, which has no runner here to make a view on, and the refusal of
a backend that has no materialized views, or none refreshed so."""
import datetime

import pytest

from datafinder import Refresh, ViewDefinition
from datafinder.sql_generator import view_statements
from datafinder_clickhouse.clickhouse_engine import ClickHouseEngine
from datafinder_databricks.databricks_engine import DatabricksDialect
from datafinder_duckdb.duckdb_engine import DuckDbEngine
from datafinder_oracle.oracle_engine import OracleEngine
from datafinder_postgres.postgres_engine import PostgresEngine
from datafinder_spark.spark_engine import SparkEngine
from model.relational import Alias, Column, Table


def _postgres() -> PostgresEngine:
    """An engine that writes SQL and connects to nothing, as the pool opens its first connection when a query runs."""
    return PostgresEngine.from_url("postgresql://user:password@localhost/db")


def _oracle() -> OracleEngine:
    return OracleEngine.from_url("oracle://user:password@localhost:1521/service")


_TRADES = Table("trading.trades", [])
_TRADES.columns = [Column("sym", "VARCHAR", _TRADES), Column("price", "DOUBLE", _TRADES)]


def _view(*, comments: bool = False) -> ViewDefinition:
    symbol = Column("sym", "VARCHAR", _TRADES)
    symbol.description = "The symbol of the instrument traded" if comments else None
    return ViewDefinition("trade_prices", "reporting", _TRADES, [Alias(symbol, "symbol")])


@pytest.mark.parametrize("runner", [DuckDbEngine(), ClickHouseEngine(), SparkEngine()], ids=lambda r: type(r).__name__)
def test_a_backend_with_no_materialized_views_refuses_one(runner):
    with pytest.raises(NotImplementedError, match="^This backend does not support materialized views$"):
        runner.ddl(_view().materialized())


@pytest.mark.parametrize("refresh, message", [
    (Refresh.every(hours=6), "This backend does not support a materialized view that is refreshed on a schedule"),
    (Refresh.on_cron("0 0 3 * * ?", "UTC"), "This backend does not support a materialized view that is refreshed on a cron schedule"),
    (Refresh.on_update(), "This backend does not support a materialized view that is refreshed when its tables change"),
    (Refresh.on_commit(), "This backend does not support a materialized view that is refreshed when a transaction commits"),
])
def test_postgresql_refreshes_only_on_request(refresh, message):
    with pytest.raises(NotImplementedError, match=f"^{message}$"):
        _postgres().ddl(_view().materialized(refresh))


def test_postgresql_drops_a_materialized_view_of_the_name_and_makes_it_with_its_data():
    statements = _postgres().ddl(_view().materialized())
    assert statements[1] == 'DROP MATERIALIZED VIEW IF EXISTS "reporting"."trade_prices"'
    assert statements[2].startswith('CREATE MATERIALIZED VIEW "reporting"."trade_prices" AS SELECT ') and statements[2].endswith(" WITH DATA")


@pytest.mark.parametrize("refresh, clause", [
    (Refresh.manual(), "REFRESH COMPLETE ON DEMAND"),
    (Refresh.every(hours=6), "REFRESH COMPLETE START WITH SYSDATE NEXT SYSDATE + 6/24"),
    (Refresh.every(days=2), "REFRESH COMPLETE START WITH SYSDATE NEXT SYSDATE + 2"),
    (Refresh.every(weeks=1), "REFRESH COMPLETE START WITH SYSDATE NEXT SYSDATE + 7"),
])
def test_oracle_refreshes_on_request_or_on_a_schedule(refresh, clause):
    assert f'BUILD IMMEDIATE {clause} AS SELECT ' in _oracle().ddl(_view().materialized(refresh))[-1]


@pytest.mark.parametrize("refresh", [Refresh.on_cron("0 0 3 * * ?", "UTC"), Refresh.on_update(), Refresh.on_commit()])
def test_oracle_refuses_a_refresh_it_is_not_asked_for_yet(refresh):
    with pytest.raises(NotImplementedError, match="^This backend does not support a materialized view that is refreshed "):
        _oracle().ddl(_view().materialized(refresh))


@pytest.mark.parametrize("refresh, clause", [
    (Refresh.manual(), ""),
    (Refresh.every(hours=1), " SCHEDULE EVERY 1 HOUR"),
    (Refresh.every(hours=6), " SCHEDULE EVERY 6 HOURS"),
    (Refresh.every(days=1), " SCHEDULE EVERY 1 DAY"),
    (Refresh.every(weeks=2), " SCHEDULE EVERY 2 WEEKS"),
    (Refresh.on_cron("0 30 3 * * ?", "UTC"), " SCHEDULE CRON '0 30 3 * * ?' AT TIME ZONE 'UTC'"),
    (Refresh.on_update(), " TRIGGER ON UPDATE"),
    (Refresh.on_update(datetime.timedelta(minutes=5)), " TRIGGER ON UPDATE AT MOST EVERY INTERVAL 5 MINUTE"),
    (Refresh.on_update(datetime.timedelta(hours=1)), " TRIGGER ON UPDATE AT MOST EVERY INTERVAL 1 HOUR"),
])
def test_databricks_writes_the_refresh_in_the_create(refresh, clause):
    statements = view_statements(_view().materialized(refresh), DatabricksDialect)
    assert statements[0] == "CREATE SCHEMA IF NOT EXISTS `reporting`"
    assert statements[1].startswith(f"CREATE OR REPLACE MATERIALIZED VIEW `reporting`.`trade_prices`{clause} AS SELECT ")


@pytest.mark.parametrize("refresh", [Refresh.every(hours=73), Refresh.every(days=32), Refresh.every(weeks=9)])
def test_databricks_refuses_a_schedule_longer_than_it_allows(refresh):
    with pytest.raises(ValueError, match="^A Databricks schedule is at most "):
        view_statements(_view().materialized(refresh), DatabricksDialect)


def test_databricks_comments_the_columns_of_a_materialized_view_after_it_is_created():
    statements = view_statements(_view(comments=True).materialized(), DatabricksDialect, comments=True)
    assert statements[-1] == "ALTER MATERIALIZED VIEW `reporting`.`trade_prices` ALTER COLUMN `symbol` COMMENT 'The symbol of the instrument traded'"


def test_a_runner_of_databricks_writes_the_ddl_with_no_connection():
    from datafinder_databricks.databricks_engine import DatabricksEngine
    assert DatabricksEngine('example.cloud.databricks.com', '/sql/1.0/warehouses/w', 'token').ddl(_view().materialized(Refresh.every(hours=6)))[1].startswith("CREATE OR REPLACE MATERIALIZED VIEW ")


def test_a_materialized_view_selects_what_the_view_it_is_made_from_selects():
    view = _view()
    assert _postgres().ddl(view)[-1].split(" AS ", 1)[1] == _postgres().ddl(view.materialized())[-1].split(" AS ", 1)[1].removesuffix(" WITH DATA")


@pytest.mark.parametrize("args, message", [
    ({}, "A schedule is every so many hours, days or weeks, one of them, but 0 were given"),
    ({"hours": 1, "days": 1}, "A schedule is every so many hours, days or weeks, one of them, but 2 were given"),
    ({"hours": 0}, "A schedule is every one or more hours, but 0 was given"),
    ({"days": -1}, "A schedule is every one or more days, but -1 was given"),
])
def test_a_schedule_is_every_one_or_more_of_one_unit(args, message):
    with pytest.raises(ValueError, match=f"^{message}$"):
        Refresh.every(**args)


def test_a_cron_schedule_has_six_fields_and_a_time_zone():
    with pytest.raises(ValueError, match="six fields"):
        Refresh.on_cron("0 0 * * *", "UTC")
    with pytest.raises(ValueError, match="needs a time zone"):
        Refresh.on_cron("0 0 0 * * ?", " ")


def test_a_refresh_on_update_is_at_most_every_minute_or_longer():
    with pytest.raises(ValueError, match="at most every minute or longer"):
        Refresh.on_update(datetime.timedelta(seconds=30))
