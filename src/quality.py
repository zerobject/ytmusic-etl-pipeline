import logging
import psycopg
from load import get_pg_dsn

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("etl.quality")


def run_quality_checks() -> dict:
    rules = {
        "FR-5.1_not_empty": "SELECT COUNT(*) > 0 FROM dwh_tracks;",
        "FR-5.1_no_null_fields": """
            SELECT COUNT(*) = 0 FROM dwh_tracks
            WHERE title IS NULL OR title = '' OR primary_artist IS NULL OR primary_artist = '';
        """,
        "FR-5.2_unique_track_id": """
            SELECT COUNT(*) = COUNT(DISTINCT track_id) FROM dwh_tracks;
        """,
        "FR-5.3_valid_duration": """
            SELECT COUNT(*) = 0 FROM dwh_tracks
            WHERE duration_sec <= 0 OR duration_sec > 600;
        """,
    }

    report = {}
    with psycopg.connect(get_pg_dsn()) as conn:
        with conn.cursor() as cur:
            for rule_name, query in rules.items():
                cur.execute(query)
                is_ok = bool(cur.fetchone()[0])
                report[rule_name] = is_ok
                if not is_ok:
                    logger.error(f"Нарушение правила качества данных: {rule_name}")
                    raise AssertionError(f"Data Quality Check Failed: {rule_name}")
                logger.info(f"Правило качества успешно пройдено: {rule_name}")

    return report
