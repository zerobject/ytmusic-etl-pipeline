import json
import logging
import os
import time
from datetime import datetime, timezone
import boto3
from botocore.client import Config
from ytmusicapi import YTMusic

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("etl.extract")


def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.getenv("MINIO_ROOT_USER", "minioadmin"),
        aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD", "minioadmin"),
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def fetch_songs_from_api(yt: YTMusic, query: str, limit: int = 20, retries: int = 3) -> list[dict]:
    """Загружает список треков из публичного API с повторными попытками при сбоях."""
    for attempt in range(1, retries + 1):
        try:
            logger.info(f"Запрос к API по теме '{query}' (попытка {attempt}/{retries})")
            items = yt.search(query=query, filter="songs", limit=limit)
            return items or []
        except Exception as exc:
            logger.warning(f"Сбой при обращении к API ({query}): {exc}")
            if attempt < retries:
                time.sleep(2 ** attempt)
    logger.error(f"Не удалось получить данные из API по запросу '{query}' после {retries} попыток")
    return []


def run_extract(queries: list[str] | None = None, limit_per_query: int = 25) -> str:
    """Извлекает выборку треков из API и сохраняет сырой JSON в MinIO."""
    if queries is None:
        queries = ["electronic music", "rock hits", "synthwave", "jazz classics"]

    # Явно передаем прокси из .env в клиент ytmusicapi
    proxy_url = os.getenv("YTMUSIC_PROXY")
    proxies = {"http": proxy_url, "https": proxy_url} if proxy_url else None
    if proxies:
        logger.info(f"Используется прокси для API: {proxy_url}")

    yt = YTMusic(proxies=proxies)
    extracted_at = datetime.now(timezone.utc).isoformat()
    raw_batch = []

    for query in queries:
        songs = fetch_songs_from_api(yt, query=query, limit=limit_per_query)
        for song in songs:
            song["_query_tag"] = query
            song["_extracted_at"] = extracted_at
            raw_batch.append(song)

    if not raw_batch:
        raise RuntimeError("API вернул пустой результат по всем запросам")

    s3 = get_s3_client()
    bucket = os.getenv("MINIO_BUCKET", "raw-api-data")

    existing_buckets = [b["Name"] for b in s3.list_buckets().get("Buckets", [])]
    if bucket not in existing_buckets:
        s3.create_bucket(Bucket=bucket)
        logger.info(f"Создан бакет Data Lake: {bucket}")

    object_key = f"raw/ytmusic_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}.json"
    s3.put_object(
        Bucket=bucket,
        Key=object_key,
        Body=json.dumps(raw_batch, ensure_ascii=False, indent=2).encode("utf-8"),
        ContentType="application/json",
    )
    logger.info(f"Успешно сохранено {len(raw_batch)} записей в s3://{bucket}/{object_key}")
    return object_key
