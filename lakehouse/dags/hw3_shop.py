from datetime import datetime, timedelta
from pathlib import Path

from airflow.decorators import dag, task
from airflow.operators.python import get_current_context
from airflow.providers.trino.hooks.trino import TrinoHook

SQL_DIR = Path("/opt/hw3/sql")

default_args = {
    'owner': 'student',
    'retries': 2,
    'retry_delay': timedelta(minutes=1),
}

@dag(
    dag_id='hw3_shop',
    start_date=datetime(2026, 3, 1),
    end_date=datetime(2026, 7, 11),
    schedule='0 0 * * *', 
    catchup=True,         
    max_active_runs=1,    
    default_args=default_args,
    tags=['hw3', 'shop'],
)
def hw3_shop_pipeline():

    @task
    def staging():
        sql = (SQL_DIR / "staging.sql").read_text(encoding="utf-8")
        hook = TrinoHook(trino_conn_id="trino_shop")
        hook.run(sql, split_statements=True)

    @task
    def intermediate():
        sql = (SQL_DIR / "intermediate.sql").read_text(encoding="utf-8")
        hook = TrinoHook(trino_conn_id="trino_shop")
        hook.run(sql, split_statements=True)

    @task
    def facts():
        day = get_current_context()["ds"]
        sql = (SQL_DIR / "facts.sql").read_text(encoding="utf-8")
        hook = TrinoHook(trino_conn_id="trino_shop")
        hook.run(sql.replace("{{ ds }}", day), split_statements=True)

    @task
    def dimensions():
        sql = (SQL_DIR / "dimensions.sql").read_text(encoding="utf-8")
        hook = TrinoHook(trino_conn_id="trino_shop")
        hook.run(sql, split_statements=True)

    @task
    def check():
        day = get_current_context()["ds"]
        sql = (SQL_DIR / "check_day.sql").read_text(encoding="utf-8")
        hook = TrinoHook(trino_conn_id="trino_shop")
        records = hook.get_records(sql.replace("{{ ds }}", day))
        
        if records:
            error_msg = f"Ошибки за {day}:\n"
            for row in records:
                error_msg += f"{row}\n"
            raise ValueError(error_msg)

    t_staging = staging()
    t_intermediate = intermediate()
    t_facts = facts()
    t_dimensions = dimensions()
    t_check = check()

    t_staging >> t_intermediate >> t_facts >> t_dimensions >> t_check
hw3_shop_pipeline()