import io
import logging
import os
import pandas as pd
import psycopg
from extract import get_s3_client

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("etl.load")


def get_pg_dsn() -> str:
    user = os.getenv("POSTGRES_USER", "dwh_user")
    password = os.getenv("POSTGRES_PASSWORD", "dwh_password")
    host = os.getenv("POSTGRES_HOST", "postgres-dwh")
    port = os.getenv("POSTGRES_PORT", "5432")
    db = os.getenv("POSTGRES_DB", "analytics_dwh")
    return f"postgresql://{user}:{password}@{host}:{port}/{db}"


DDL_STATEMENTS = """
CREATE TABLE IF NOT EXISTS dwh_tracks (
    track_id VARCHAR(32) PRIMARY KEY,
    title TEXT NOT NULL,
    primary_artist TEXT NOT NULL,
    all_artists TEXT NOT NULL,
    album TEXT NOT NULL,
    duration_sec INTEGER NOT NULL CHECK (duration_sec >= 0),
    is_explicit BOOLEAN NOT NULL DEFAULT FALSE,
    category_tag TEXT,
    extracted_at TIMESTAMPTZ NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
"""

UPSERT_SQL = """
INSERT INTO dwh_tracks (
    track_id, title, primary_artist, all_artists, album,
    duration_sec, is_explicit, category_tag, extracted_at
)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (track_id) DO UPDATE SET
    title = EXCLUDED.title,
    primary_artist = EXCLUDED.primary_artist,
    all_artists = EXCLUDED.all_artists,
    album = EXCLUDED.album,
    duration_sec = EXCLUDED.duration_sec,
    is_explicit = EXCLUDED.is_explicit,
    category_tag = EXCLUDED.category_tag,
    extracted_at = EXCLUDED.extracted_at,
    loaded_at = NOW();
"""


def run_load(processed_object_key: str) -> int:
    """Загружает данные из Parquet в PostgreSQL 18."""
    s3 = get_s3_client()
    bucket = os.getenv("MINIO_BUCKET", "raw-api-data")

    response = s3.get_object(Bucket=bucket, Key=processed_object_key)
    df = pd.read_parquet(io.BytesIO(response["Body"].read()))

    rows = list(
        df[[
            "track_id", "title", "primary_artist", "all_artists", "album",
            "duration_sec", "is_explicit", "category_tag", "extracted_at"
        ]].itertuples(index=False, name=None)
    )

    with psycopg.connect(get_pg_dsn()) as conn:
        with conn.cursor() as cur:
            cur.execute(DDL_STATEMENTS)
            cur.executemany(UPSERT_SQL, rows)
        conn.commit()

    logger.info(f"В таблицу dwh_tracks (PostgreSQL 18) загружено записей: {len(rows)}")
    return len(rows)
