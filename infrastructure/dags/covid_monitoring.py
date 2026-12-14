from datetime import datetime, timedelta, timezone
from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    'covid_monitoring',
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={'owner': 'student', 'retries': 1,
                  'retry_delay': timedelta(minutes=1),
                  'execution_timeout': timedelta(minutes=15)},
) as dag:
    load_raw = BashOperator(task_id='load_raw', bash_command='/usr/local/bin/python /opt/project/scripts/load_raw.py')
    data_quality = BashOperator(task_id='data_quality', bash_command='/usr/local/bin/python /opt/project/scripts/data_quality.py')
    preprocess = BashOperator(task_id='preprocess', bash_command='/usr/local/bin/python /opt/project/scripts/preprocess.py')
    sql_analysis = BashOperator(task_id='sql_analysis', bash_command='/usr/local/bin/python /opt/project/scripts/sql_analysis.py')
    visualization = BashOperator(task_id='visualization', bash_command='/usr/local/bin/python /opt/project/scripts/visualization.py')

    load_raw >> data_quality >> preprocess >> sql_analysis >> visualization
