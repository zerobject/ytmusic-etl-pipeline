# ETL-конвейер метаданных YouTube Music

> README is available in [English](/README.md)!

Автоматизированный ETL-конвейер для извлечения, очистки, валидации и загрузки метаданных музыкальных треков из публичного API YouTube Music в аналитическое хранилище данных (Data Warehouse).

## Архитектура и поток данных

![](/docs/pipeline-architecture.svg)

1. Extract (`src/extract.py`): извлечение метаданных треков через ytmusicapi с встроенным механизмом повторных попыток (retry) и сохранение необработанных JSON-данных в MinIO (S3-совместимый Data Lake).
2. Transform (`src/transform.py`): нормализация текстовых полей, перевод длительности в секунды, дедупликация записей по track_id, фильтрация невалидных записей и длинных компиляций (> 10 минут), сериализация данных в формат Apache Parquet.
3. Load (`src/load.py`): идемпотентная загрузка (UPSERT) очищенных записей в таблицу dwh_tracks СУБД PostgreSQL 18.
4. Quality Check (`src/quality.py`): автоматический аудит качества данных (проверка полноты, уникальности ключей и ограничений по длительности) непосредственно в целевом DWH.
5. Orchestration (`dags/api_to_postgres_dag.py`): управление расписанием, зависимостями задач и изолированным выполнением в окружении Python 3.15 с помощью Apache Airflow 3.4.

## Технологический стек

• Язык программирования: Python 3.15  
• Оркестратор: Apache Airflow 3.4 (Task SDK, LocalExecutor)  
• Обработка данных: Pandas, PyArrow, ytmusicapi  
• Хранилища данных: MinIO (S3 Data Lake), PostgreSQL 18 (Data Warehouse, psycopg v3)  
• Инфраструктура: Docker, Docker Compose (compose.yaml)  
• Тестирование: pytest, pytest-cov (покрытие кода — 82%)

## Структура проекта

![](docs/project-structure.svg)

## Быстрый старт

1. Клонируйте репозиторий и создайте файл конфигурации:

```shell
git clone https://github.com/zerobject/ytmusic-etl-pipeline
cd ytmusic-etl-pipeline
cp .env.example .env
```

(При необходимости обновите пароли или раскомментируйте YTMUSIC_PROXY в файле .env, если этого требует ваша сеть).

2. Запустите инфраструктуру одной командой:

```shell
docker compose up -d --build
```

3. Доступ к веб-интерфейсам сервисов:  
	• Apache Airflow UI: http://localhost:8080  
	• MinIO Console: http://localhost:9001 (учётные данные из .env)  
	• PostgreSQL 18: localhost:5432  
4. Запуск конвейера: в интерфейсе Airflow активируйте DAG ytmusic_media_enrichment и нажмите Trigger.

## Тестирование

Для локального запуска тестов и проверки покрытия кода выполните:

```shell
# Модульные тесты и отчёт о покрытии (82%)
pytest tests/test_etl_unit.py --cov=src --cov-report=term-missing

# Интеграционные тесты (требуют запущенных контейнеров MinIO и PostgreSQL)
pytest tests/test_etl_integration.py -v

# Нагрузочное тестирование на 100 000 записей (~9.25 с)
pytest tests/test_etl_performance.py -v -s
```
