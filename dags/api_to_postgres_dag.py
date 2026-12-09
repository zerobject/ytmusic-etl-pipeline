from datetime import datetime, timedelta
from airflow.sdk import dag, task

default_args = {
    "owner": "student",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}


@dag(
    dag_id="ytmusic_media_enrichment",
    default_args=default_args,
    schedule="@daily",
    start_date=datetime(2026, 9, 1),
    catchup=False,
    tags=["etl", "ytmusic", "postgres18"],
)
def ytmusic_enrichment_pipeline():
    @task.external_python(python="/opt/etl_venv/bin/python")
    def extract():
        import sys
        sys.path.append("/opt/airflow/src")
        from extract import run_extract
        return run_extract()

    @task.external_python(python="/opt/etl_venv/bin/python")
    def transform(raw_key: str):
        import sys
        sys.path.append("/opt/airflow/src")
        from transform import run_transform
        return run_transform(raw_key)

    @task.external_python(python="/opt/etl_venv/bin/python")
    def load(processed_key: str):
        import sys
        sys.path.append("/opt/airflow/src")
        from load import run_load
        return run_load(processed_key)

    @task.external_python(python="/opt/etl_venv/bin/python")
    def quality_check(loaded_count: int):
        import sys
        sys.path.append("/opt/airflow/src")
        from quality import run_quality_checks
        return run_quality_checks()

    raw_s3_key = extract()
    processed_s3_key = transform(raw_s3_key)
    count = load(processed_s3_key)
    quality_check(count)


ytmusic_enrichment_pipeline()
