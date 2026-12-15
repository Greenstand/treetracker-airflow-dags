# This DAG refreshs the webmap database species_stat materialzied view.

from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
import psycopg2.extras
from airflow.utils.dates import days_ago
from lib.utils import on_failure_callback


# These args will get passed on to each operator
# You can override them on a per-task basis during operator initialization
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email': ['airflow@example.com'],
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
    'retry_delay': timedelta(minutes=5),
    'on_failure_callback': on_failure_callback, # needs to be set in default_args to work correctly: https://github.com/apache/airflow/issues/26760
}

with DAG(
    dag_id='refresh_webmap_db_species_stat_view',
    default_args=default_args,
    description='Refresh the material view in the webmap database.',
    schedule_interval="@daily",
    start_date=days_ago(2),
    catchup=False,
    tags=['webmap'],
) as dag:

    postgresConnId = "postgres_default"

    # Python function to refresh the views
    def view_refresh(ds, **kwargs):
        
        db = PostgresHook(postgres_conn_id=postgresConnId)
        conn = db.get_conn()
        
        # CONCURRENTLY keeps the view readable while it refreshes. It needs the
        # unique index species_stat_tree_id_uidx on webmap.species_stat (tree_id).
        sql = 'REFRESH MATERIALIZED VIEW CONCURRENTLY webmap.species_stat'

        # No try/except: an error must fail the task, so that
        # on_failure_callback sends the alert.
        cur = conn.cursor()
        cur.execute(sql)
        cur.close()
        conn.commit()

    task = PythonOperator(
        task_id='refresh_webmap_species_stat',
        python_callable=view_refresh,
    )

    task
