import io
import json
import logging
import os

import pandas as pd

from extract import get_s3_client

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("etl.transform")


def duration_to_seconds(duration_str: str | None) -> int:
    if not duration_str or not isinstance(duration_str, str):
        return 0

    try:
        parts = [int(p) for p in duration_str.strip().split(":")]

        if len(parts) == 2:
            return parts[0] * 60 + parts[1]

        if len(parts) == 3:
            return parts[0] * 3600 + parts[1] * 60 + parts[2]

    except ValueError:
        return 0

    return 0


def transform_records(raw_data: list[dict]) -> pd.DataFrame:
    rows = []

    for item in raw_data:
        artists_list = item.get("artists") or []
        primary_artist = artists_list[0].get("name", "") if artists_list else ""
        all_artists = ", ".join(a.get("name", "").strip() for a in artists_list if a.get("name"))

        album_obj = item.get("album")
        album_name = album_obj.get("name", "") if isinstance(album_obj, dict) else ""

        rows.append({
            "track_id": str(item.get("videoId") or "").strip(),
            "title": str(item.get("title") or "").strip(),
            "primary_artist": primary_artist.strip() or "Unknown",
            "all_artists": all_artists or "Unknown",
            "album": album_name.strip() or "Single",
            "duration_sec": duration_to_seconds(item.get("duration")),
            "is_explicit": bool(item.get("isExplicit", False)),
            "category_tag": str(item.get("_query_tag") or "").strip(),
            "extracted_at": item.get("_extracted_at"),
        })

    df = pd.DataFrame(rows)

    if df.empty:
        return df

    df = df[
        (df["track_id"] != "") &
        (df["title"] != "") &
        (df["duration_sec"] > 0) &
        (df["duration_sec"] <= 600)
    ]

    for col in ("title", "primary_artist", "all_artists", "album"):
        df[col] = df[col].str.replace(r"\s+", " ", regex=True).str.strip()

    initial_count = len(df)
    df = df.drop_duplicates(subset=["track_id"], keep="first").copy()
    logger.info(f"Удалено дубликатов: {initial_count - len(df)}")

    df["duration_sec"] = df["duration_sec"].astype("int64")
    df["extracted_at"] = pd.to_datetime(df["extracted_at"], utc=True)

    return df


def run_transform(raw_object_key: str) -> str:
    s3 = get_s3_client()
    bucket = os.getenv("MINIO_BUCKET", "raw-api-data")

    logger.info(f"Загрузка сырого файла s3://{bucket}/{raw_object_key}")
    response = s3.get_object(Bucket=bucket, Key=raw_object_key)
    raw_data = json.loads(response["Body"].read().decode("utf-8"))

    df = transform_records(raw_data)

    if df.empty:
        raise ValueError("После очистки не осталось ни одной валидной записи")

    processed_key = raw_object_key.replace("raw/", "processed/").replace(".json", ".parquet")
    buffer = io.BytesIO()
    df.to_parquet(buffer, index=False)

    s3.put_object(
        Bucket=bucket,
        Key=processed_key,
        Body=buffer.getvalue(),
        ContentType="application/octet-stream",
    )
    logger.info(f"Очищенные данные ({len(df)} строк) сохранены в s3://{bucket}/{processed_key}")
    return processed_key
