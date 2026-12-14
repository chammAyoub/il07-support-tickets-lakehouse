from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="weekly_retrain_compaction",
    start_date=datetime(2026, 1, 1),
    schedule="@weekly",
    catchup=False,
    default_args={"owner": "zainab", "retries": 1,
                  "retry_delay": timedelta(minutes=5)},
) as dag:

    retrain_nlp = BashOperator(
        task_id="retrain_nlp",
        bash_command=(
            "cd /opt/il07 && python -m spark_jobs.train_nlp_model "
            "--input data/train_tickets.csv --overwrite"
        ),
    )

    hudi_compaction = BashOperator(
        task_id="hudi_compaction",
        bash_command=(
            "cd /opt/il07 && python -m lakehouse.hudi_maintenance "
            "--action all --retain-commits 5"
        ),
    )

    retrain_nlp >> hudi_compaction
