import io
import json
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from extract import fetch_songs_from_api, run_extract
from load import run_load
from quality import run_quality_checks
from transform import duration_to_seconds, transform_records, run_transform


# Extract Tests

def test_fetch_songs_from_api_success():
    mock_yt = MagicMock()
    mock_yt.search.return_value = [{"videoId": "123", "title": "Song 1"}]

    result = fetch_songs_from_api(mock_yt, query="rock", limit=5)
    assert len(result) == 1
    assert result[0]["videoId"] == "123"


@patch("extract.time.sleep", return_value=None)
def test_fetch_songs_from_api_retry_failure(mock_sleep):
    mock_yt = MagicMock()
    mock_yt.search.side_effect = Exception("API Error")

    result = fetch_songs_from_api(mock_yt, query="rock", retries=2)
    assert result == []
    assert mock_yt.search.call_count == 2


@patch("extract.get_s3_client")
@patch("extract.YTMusic")
def test_run_extract_success(mock_yt_cls, mock_get_s3):
    mock_yt = mock_yt_cls.return_value
    mock_yt.search.return_value = [{"videoId": "v1", "title": "Track 1"}]

    mock_s3 = MagicMock()
    mock_s3.list_buckets.return_value = {"Buckets": []}
    mock_get_s3.return_value = mock_s3

    key = run_extract(queries=["jazz"], limit_per_query=1)

    assert key.startswith("raw/ytmusic_") and key.endswith(".json")
    mock_s3.create_bucket.assert_called_once()
    mock_s3.put_object.assert_called_once()


# Transform Tests

def test_duration_to_seconds():
    assert duration_to_seconds("03:45") == 225
    assert duration_to_seconds("1:02:10") == 3730
    assert duration_to_seconds("invalid") == 0
    assert duration_to_seconds(None) == 0


def test_transform_records_cleaning_and_deduplication():
    sample_raw = [
        {
            "videoId": "abc12345",
            "title": "  Midnight   City  ",
            "artists": [{"name": "M83"}],
            "album": {"name": "Hurry Up, We're Dreaming"},
            "duration": "04:03",
            "isExplicit": False,
            "_query_tag": "electronic",
            "_extracted_at": "2026-12-09T12:00:00+00:00",
        },
        # Дубликат по videoId
        {
            "videoId": "abc12345",
            "title": "Midnight City",
            "artists": [{"name": "M83"}],
            "album": {"name": "Hurry Up, We're Dreaming"},
            "duration": "04:03",
            "isExplicit": False,
            "_query_tag": "synthwave",
            "_extracted_at": "2026-12-09T12:00:00+00:00",
        },
        # Некорректная запись без videoId (должна отфильтроваться)
        {
            "videoId": "",
            "title": "Broken Track",
            "artists": [],
            "duration": "02:10",
            "_query_tag": "electronic",
            "_extracted_at": "2026-12-09T12:00:00+00:00",
        },
        # DJ-сет длиннее 10 минут (должен отфильтроваться)
        {
            "videoId": "djset999",
            "title": "Deep House Mix 1 Hour",
            "artists": [{"name": "DJ Mix"}],
            "duration": "45:00",
            "_query_tag": "electronic",
            "_extracted_at": "2026-12-09T12:00:00+00:00",
        },
    ]

    df = transform_records(sample_raw)

    assert len(df) == 1
    row = df.iloc[0]
    assert row["track_id"] == "abc12345"
    assert row["title"] == "Midnight City"
    assert row["primary_artist"] == "M83"
    assert row["duration_sec"] == 243


@patch("transform.get_s3_client")
def test_run_transform_s3_flow(mock_get_s3):
    raw_payload = [{
        "videoId": "t1",
        "title": "Test Song",
        "artists": [{"name": "Artist"}],
        "duration": "02:00",
        "_query_tag": "pop",
        "_extracted_at": "2026-12-09T12:00:00+00:00",
    }]
    mock_s3 = MagicMock()
    mock_s3.get_object.return_value = {
        "Body": io.BytesIO(json.dumps(raw_payload).encode("utf-8"))
    }
    mock_get_s3.return_value = mock_s3

    out_key = run_transform("raw/ytmusic_test.json")
    assert out_key == "processed/ytmusic_test.parquet"
    mock_s3.put_object.assert_called_once()


# Load Tests

@patch("load.psycopg.connect")
@patch("load.get_s3_client")
def test_run_load_success(mock_get_s3, mock_pg_connect):
    df = pd.DataFrame([{
        "track_id": "t1",
        "title": "Test Song",
        "primary_artist": "Artist",
        "all_artists": "Artist",
        "album": "Single",
        "duration_sec": 120,
        "is_explicit": False,
        "category_tag": "pop",
        "extracted_at": pd.to_datetime("2026-12-09T12:00:00Z"),
    }])
    buf = io.BytesIO()
    df.to_parquet(buf, index=False)
    buf.seek(0)

    mock_s3 = MagicMock()
    mock_s3.get_object.return_value = {"Body": buf}
    mock_get_s3.return_value = mock_s3

    mock_conn = MagicMock()
    mock_pg_connect.return_value.__enter__.return_value = mock_conn

    inserted_count = run_load("processed/ytmusic_test.parquet")
    assert inserted_count == 1
    mock_conn.commit.assert_called_once()


# Quality Tests

@patch("quality.psycopg.connect")
def test_run_quality_checks_pass(mock_pg_connect):
    mock_conn = MagicMock()
    mock_cur = MagicMock()
    mock_cur.fetchone.return_value = (True,)
    mock_conn.cursor.return_value.__enter__.return_value = mock_cur
    mock_pg_connect.return_value.__enter__.return_value = mock_conn

    report = run_quality_checks()
    assert all(report.values())
    assert len(report) == 4


@patch("quality.psycopg.connect")
def test_run_quality_checks_fail(mock_pg_connect):
    mock_conn = MagicMock()
    mock_cur = MagicMock()
    mock_cur.fetchone.return_value = (False,)
    mock_conn.cursor.return_value.__enter__.return_value = mock_cur
    mock_pg_connect.return_value.__enter__.return_value = mock_conn

    with pytest.raises(AssertionError, match="Data Quality Check Failed"):
        run_quality_checks()
