import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

from lib.session_time_chopping import (
    DEFAULT_BUFFER_DEGREES,
    DEFAULT_DISTANCE_METERS,
    DEFAULT_LIMIT,
    DEFAULT_MIN_AGE_HOURS,
    DEFAULT_TIME_GAP_SECONDS,
    process_pending_sessions,
)
from lib.utils import on_failure_callback


# These args will get passed on to each operator
# You can override them on a per-task basis during operator initialization
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email': ['x6i4h0c1i4v9l5t6@greenstand.slack.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'on_failure_callback': on_failure_callback,  # needs to be set in default_args to work correctly: https://github.com/apache/airflow/issues/26760
}


def _env_int(name, default):
    return int(os.getenv(name, str(default)))


def _env_float(name, default):
    return float(os.getenv(name, str(default)))


with DAG(
    'session-time-chopping',
    default_args=default_args,
    description='The session time chopping job computes the session_segment for each raw_capture in a session',
    schedule_interval="@daily",
    start_date=datetime(2021, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=['capture_matching'],
) as dag:

    postgres_conn_id = os.getenv("SESSION_CHOP_POSTGRES_CONN_ID", "postgres_default")

    def chop_sessions(ds=None, **kwargs):
        db = PostgresHook(postgres_conn_id=postgres_conn_id)
        conn = db.get_conn()
        try:
            result = process_pending_sessions(
                conn,
                limit=_env_int("SESSION_CHOP_LIMIT", DEFAULT_LIMIT),
                min_age_hours=_env_int("SESSION_CHOP_MIN_AGE_HOURS", DEFAULT_MIN_AGE_HOURS),
                time_gap_seconds=_env_int("SESSION_CHOP_TIME_GAP_SECONDS", DEFAULT_TIME_GAP_SECONDS),
                distance_meters=_env_float("SESSION_CHOP_DISTANCE_METERS", DEFAULT_DISTANCE_METERS),
                buffer_degrees=_env_float("SESSION_CHOP_BUFFER_DEGREES", DEFAULT_BUFFER_DEGREES),
            )
        finally:
            conn.close()

        print("session_time_chopping result:", result)
        if result["errors"]:
            raise RuntimeError(
                "session_time_chopping failed for %d session(s): %s"
                % (len(result["errors"]), result["errors"][:5])
            )
        return result

    chop_session = PythonOperator(
        task_id='chop_session',
        python_callable=chop_sessions,
    )

    print_date = BashOperator(
        task_id='print_date',
        bash_command='date',
    )

    chop_session >> print_date
