from datetime import datetime, timedelta
from pathlib import Path

from airflow.decorators import dag, task
from airflow.operators.python import get_current_context
from airflow.providers.trino.hooks.trino import TrinoHook

SQL_DIR = Path("/opt/hw3/sql")


def read_sql(name, day=None):
    sql = (SQL_DIR / name).read_text(encoding="utf-8")
    if day is not None:
        sql = sql.replace("{{ ds }}", day)
    return sql


@dag(
    dag_id="hw3_shop",
    schedule="0 0 * * *",
    start_date=datetime(2026, 3, 1),
    end_date=datetime(2026, 7, 11),
    catchup=True,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
)
def hw3_shop():
    @task
    def staging():
        TrinoHook(trino_conn_id="trino_shop").run(read_sql("staging.sql"), split_statements=True)

    @task
    def intermediate():
        TrinoHook(trino_conn_id="trino_shop").run(read_sql("intermediate.sql"), split_statements=True)

    @task
    def facts():
        day = get_current_context()["ds"]
        TrinoHook(trino_conn_id="trino_shop").run(read_sql("facts.sql", day), split_statements=True)

    @task
    def dimensions():
        TrinoHook(trino_conn_id="trino_shop").run(read_sql("dimensions.sql"), split_statements=True)

    @task
    def check():
        day = get_current_context()["ds"]
        rows = TrinoHook(trino_conn_id="trino_shop").get_records(read_sql("check_day.sql", day))
        if rows:
            raise ValueError(f"Нарушения за {day}: {rows}")

    staging() >> intermediate() >> facts() >> dimensions() >> check()


hw3_shop()
