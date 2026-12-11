from airflow.decorators import dag
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'g3',
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

@dag(
    dag_id="g3_spotify_medallion",
    description="Lanza en Databricks el job Bronze -> Silver -> Gold cuando g3_spotify_ingesta termina.",
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule=None, # lo dispara g3_spotify_ingesta
    catchup=False,
    max_active_runs=1,
    tags=["g3", "spotify", "databricks", "medallion"],
)
def g3_spotify_medallion():
    # La conexión databricks_default (host + token) se crea en Airflow, nunca en el repo
    DatabricksRunNowOperator(
        task_id="job_medallion",
        databricks_conn_id="databricks_default",
        job_name="g3_spotify_medallion",
    )

dag = g3_spotify_medallion()
