import io
import os
import time

import psycopg

from extract import get_s3_client
from load import get_pg_dsn, run_load
from transform import transform_records

os.environ.setdefault("MINIO_ENDPOINT", "http://localhost:9000")
os.environ.setdefault("POSTGRES_HOST", "localhost")


def generate_synthetic_tracks(count: int = 100_000) -> list[dict]:
    """Генерирует массив из 100 000 синтетических записей метаданных треков."""
    return [
        {
            "videoId": f"perf_vid_{i:06d}",
            "title": f"Synthetic Track Title #{i}",
            "artists": [{"name": f"Artist {i % 500}"}],
            "album": {"name": f"Album {i % 1000}"},
            "duration": f"{(i % 5) + 1:02d}:{i % 60:02d}",
            "isExplicit": (i % 7 == 0),
            "_query_tag": "perf_benchmark",
            "_extracted_at": "2026-12-10T00:00:00+00:00",
        }
        for i in range(count)
    ]


def test_performance_100k_records():
    """Замеряет время очистки, сериализации и загрузки 100 000 записей (порог < 300 сек)."""
    records_count = 100_000
    raw_records = generate_synthetic_tracks(records_count)

    s3 = get_s3_client()
    bucket = os.getenv("MINIO_BUCKET", "raw-api-data")
    perf_key = "processed/perf_100k_benchmark.parquet"

    try:
        t_start = time.perf_counter()

        # Этап 1: Трансформация и очистка 100 000 записей в Pandas
        t_transform_start = time.perf_counter()
        df = transform_records(raw_records)
        t_transform = time.perf_counter() - t_transform_start
        assert len(df) == records_count

        # Этап 2: Сохранение Parquet в MinIO
        buf = io.BytesIO()
        df.to_parquet(buf, index=False)
        s3.put_object(Bucket=bucket, Key=perf_key, Body=buf.getvalue())

        # Этап 3: Пакетная загрузка в PostgreSQL 18
        t_load_start = time.perf_counter()
        loaded = run_load(perf_key)
        t_load = time.perf_counter() - t_load_start
        assert loaded == records_count

        total_elapsed = time.perf_counter() - t_start

        print(
            f"\n[BENCHMARK 100K] Transform: {t_transform:.2f} с | "
            f"Load (PG18): {t_load:.2f} с | Итого: {total_elapsed:.2f} с"
        )

        # Целевой ориентир из методички: обработка 100 000 записей < 5 минут (300 сек)
        assert total_elapsed < 300.0, f"Превышено время обработки: {total_elapsed:.2f} с"

    finally:
        # Очищаем тестовые 100 000 строк из MinIO и PostgreSQL после замера
        s3.delete_object(Bucket=bucket, Key=perf_key)
        with psycopg.connect(get_pg_dsn()) as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM dwh_tracks WHERE category_tag = 'perf_benchmark';")
            conn.commit()
