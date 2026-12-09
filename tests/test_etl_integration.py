import json
import os
import psycopg
import pytest

from extract import get_s3_client
from load import get_pg_dsn, run_load
from quality import run_quality_checks
from transform import run_transform

# Настраиваем адреса для запуска тестов с хост-машины (Windows) к контейнерам Docker
os.environ.setdefault("MINIO_ENDPOINT", "http://localhost:9000")
os.environ.setdefault("POSTGRES_HOST", "localhost")


@pytest.fixture
def sample_s3_raw_file():
    """Создает реальный тестовый JSON-файл в MinIO и удаляет его после теста."""
    s3 = get_s3_client()
    bucket = os.getenv("MINIO_BUCKET", "raw-api-data")

    existing = [b["Name"] for b in s3.list_buckets().get("Buckets", [])]
    if bucket not in existing:
        s3.create_bucket(Bucket=bucket)

    raw_key = "raw/integration_test_sample.json"
    processed_key = "processed/integration_test_sample.parquet"

    payload = [
        {
            "videoId": "int_test_001",
            "title": "Integration Track One",
            "artists": [{"name": "Test Band"}],
            "album": {"name": "Test Album"},
            "duration": "03:30",
            "isExplicit": False,
            "_query_tag": "integration_test",
            "_extracted_at": "2026-12-10T00:00:00+00:00",
        },
        {
            "videoId": "int_test_002",
            "title": "Integration Track Two",
            "artists": [{"name": "Solo Artist"}],
            "album": None,
            "duration": "04:15",
            "isExplicit": True,
            "_query_tag": "integration_test",
            "_extracted_at": "2026-12-10T00:00:00+00:00",
        },
    ]

    s3.put_object(
        Bucket=bucket,
        Key=raw_key,
        Body=json.dumps(payload).encode("utf-8"),
        ContentType="application/json",
    )

    yield raw_key

    # Очистка артефактов после завершения теста
    s3.delete_object(Bucket=bucket, Key=raw_key)
    s3.delete_object(Bucket=bucket, Key=processed_key)
    with psycopg.connect(get_pg_dsn()) as conn:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM dwh_tracks WHERE category_tag = 'integration_test';")
        conn.commit()


def test_integration_s3_to_postgres_and_idempotency(sample_s3_raw_file):
    """Проверяет связку MinIO -> Transform -> Load -> PostgreSQL 18 -> Quality и идемпотентность."""
    # 1. Трансформация реального объекта из MinIO в Parquet
    processed_key = run_transform(sample_s3_raw_file)
    assert processed_key == "processed/integration_test_sample.parquet"

    # 2. Первая загрузка в PostgreSQL 18
    loaded_first = run_load(processed_key)
    assert loaded_first == 2

    # 3. Повторная загрузка тех же данных (проверка идемпотентности NFR-3)
    loaded_second = run_load(processed_key)
    assert loaded_second == 2

    with psycopg.connect(get_pg_dsn()) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM dwh_tracks WHERE category_tag = 'integration_test';")
            count_in_db = cur.fetchone()[0]
    assert count_in_db == 2, "Нарушена идемпотентность: появились дубликаты при повторной загрузке"

    # 4. Проверка правил качества данных в реальной БД
    report = run_quality_checks()
    assert all(report.values())
