# ДЗ 5 — Аналитический конвейер онлайн-кинотеатра (ClickHouse + Kafka + PostgreSQL + Grafana + MinIO S3)

Полноценный end-to-end конвейер сбора, потоковой доставки, OLAP-агрегации, визуализации и архивной выгрузки продуктовой аналитики онлайн-кинотеатра.

Стек: **Python 3.11 (FastAPI)**, **Apache Kafka (2 брокера KRaft)**, **Confluent Schema Registry (Avro)**, **ClickHouse**, **PostgreSQL**, **MinIO (S3 + Parquet)**, **Grafana**.

---

## 1. Архитектура конвейера

```mermaid
flowchart LR
    Client["Клиент / Генератор когорт (14 дней)"] -->|HTTP POST /events| MS["movie-service (:8085)"]
    MS -->|Регистрация схемы movie-events-value| SR["Schema Registry (:8091)"]
    MS -->|"AvroConfluent (key = user_id, acks=all)"| K["Kafka KRaft Cluster\nkafka-1 + kafka-2\n3 partitions, RF=2, min.ISR=1"]

    K -->|AvroConfluent + 3 consumers| CHK["ClickHouse\nmovie_events_kafka (Kafka Engine)"]
    SR -.->|Схема по schema_id| CHK
    CHK -->|Materialized View| CHR["ClickHouse\nmovie_events_raw (MergeTree)"]

    CHR -->|"SQL агрегации + оконные функции\n(ClickHouse ONLY, не Kafka!)"| AGG["aggregation-service (:8086)\nAPScheduler + HTTP triggers"]
    AGG -->|ReplacingMergeTree| CHA["ClickHouse агрегаты\ndaily_metrics\ndaily_top_movies\nretention_cohorts"]
    AGG -->|"ON CONFLICT DO UPDATE\n(идемпотентный upsert)"| PG["PostgreSQL (:5435)\ndaily_aggregates\ndaily_top_movies\nretention_cohorts_pg"]

    CHA -->|"Запросы ТОЛЬКО к агрегатам"| GRAF["Grafana (:3005)\nRetention Cohort Heatmap + KPI"]
    PG -->|Чтение дневных агрегатов| EXP["S3 Parquet Exporter\n(pyarrow + boto3)"]
    EXP -->|"s3://movie-analytics/daily/YYYY-MM-DD/aggregates.parquet"| S3["MinIO S3 (:9010 / :9011)"]
```

---

## 2. Покрытие критериев задания

| # | Критерий | Реализация в проекте |
|---|----------|----------------------|
| **1** | **Kafka-топик + Avro-схема в Schema Registry** | Схема `schemas/movie_event.avsc` со всеми 8 полями (`event_id`, `user_id`, `movie_id`, `event_type`, `timestamp` с `timestamp-millis`, `device_type`, `session_id`, `progress_seconds`) регистрируется под субъектом `movie-events-value`. Топик `movie-events` создаётся контейнером `kafka-init` (`3` партиции, `RF=2`, `min.insync.replicas=1`). |
| **2** | **Producer (`movie-service`)** | `POST /events` с двойной валидацией (Pydantic + Avro, `422`/`400` на невалидных данных), публикация в Kafka с ключом `user_id`, `acks=all`, экспоненциальным backoff retry, структурным логированием (`event_id`, `event_type`, `timestamp`). Плюс генератор реалистичных сессий и 14-дневных когорт (`AUTO_SEED_DAYS=14`, `POST /generator/seed`, `/generator/start`, `/generator/stop`). |
| **3** | **ClickHouse Ingestion & Storage** | `clickhouse/init/01_init.sql`: `movie_events_kafka` (`ENGINE = Kafka`, `AvroConfluent`, `kafka_num_consumers = 3`), `movie_events_raw` (`MergeTree`, `PARTITION BY toYYYYMM(timestamp)`, `ORDER BY (toDate(timestamp), event_type, user_id, timestamp)`), `mv_movie_events_kafka_to_raw`, а также витрины агрегатов `daily_metrics`, `daily_top_movies`, `retention_cohorts` (`ReplacingMergeTree(computed_at)`). |
| **4** | **Интеграционный автотест** | `tests/test_pipeline.py` (`make test-integration`) — воспроизводимый однокомандный E2E-тест: проверяет Schema Registry, отклонение невалидного события, отправку уникального события в `movie-service` -> опрос `movie_events_raw` в ClickHouse -> проверку всех полей -> очистку тестовой записи -> идемпотентность агрегации и S3-экспорта. |
| **5** | **Сервис агрегации -> ClickHouse + PostgreSQL** | `services/aggregation-service`: читает сырые события только из ClickHouse (не из Kafka), считает все 5 метрик (DAU, среднее время просмотра, топ фильмов через `row_number() OVER`, конверсия досмотра `VIEW_FINISHED / VIEW_STARTED`, Retention D1/D7 + когортная матрица `Day 0..Day 7` через `min() OVER (PARTITION BY user_id)`), материализует в ClickHouse и идемпотентно сохраняет в PostgreSQL (`ON CONFLICT DO UPDATE` + автомиграции + retry/backoff). Расписание `AGGREGATION_INTERVAL_SECONDS` + ручные эндпоинты `/aggregate`, `/aggregate/backfill`. |
| **6** | **Дашборд Grafana** | Автопровижининг источника `grafana-clickhouse-datasource` и дашборда `grafana/dashboards/cinema_analytics.json`. Все панели читают **только** агрегированные таблицы (`retention_cohorts`, `daily_metrics`, `daily_top_movies`), никогда `movie_events_raw`. Включает обязательную **Retention Cohort Heatmap** (`cohort_date` × `Day 0..Day 7`) + DAU, Conversion %, Avg Watch Time, Retention D1/D7, Top Movies. |
| **7** | **Выгрузка в S3 (Parquet -> MinIO)** | Читает дневные агрегаты из **PostgreSQL**, формирует Snappy-сжатый Parquet (`pyarrow`) и загружает в `s3://movie-analytics/daily/YYYY-MM-DD/aggregates.parquet` (идемпотентная перезапись). Ежедневный cron-запуск + ручной триггер `POST /export?date=YYYY-MM-DD` + логирование ошибок и повтор на следующем цикле. |
| **8** | **Отказоустойчивый Kafka** | 2-брокерный KRaft-кластер (`kafka-1`, `kafka-2`), `replication.factor=2`, `min.insync.replicas=1`, Schema Registry (`RF=2`), `healthcheck` на каждом сервисе в `docker-compose.yml`. |

---

## 3. Ключевые архитектурные решения и их обоснование

### 3.1. Выбор ключа партиционирования Kafka: `user_id`
В качестве ключа Kafka-сообщений выбран **`user_id`** (а не `movie_id` или случайный ключ):
1. **Гарантия порядка событий в рамках сессии пользователя:** Kafka гарантирует строгий FIFO-порядок только внутри одной партиции. С ключом `user_id` вся цепочка действий одного зрителя (`SEARCHED -> VIEW_STARTED -> VIEW_PAUSED -> VIEW_RESUMED -> VIEW_FINISHED -> LIKED`) попадает в одну и ту же партицию, сохраняя причинно-следственный порядок.
2. **Защита от перекоса партиций (hot partitions):** В онлайн-кинотеатре премьерный блокбастер может генерировать 30–50% всего трафика; ключ `movie_id` привёл бы к перегрузке одной партиции и простою двух других. Пользователей на порядки больше, и их активность равномерно распределяется по всем 3 партициям (и всем 3 consumer-потокам ClickHouse `kafka_num_consumers = 3`).

### 3.2. Формат сериализации: Apache Avro + Confluent Schema Registry
- Используется бинарный **Confluent Avro Wire Format** (`0x00` + 4-байтовый big-endian `schema_id` + Avro payload), зарегистрированный в Schema Registry под субъектом `movie-events-value`.
- **Преимущества:** строгая типизация (включая `enum` для `event_type`/`device_type` и логический тип `timestamp-millis`), компактный размер без повторения имён полей в каждом сообщении, безопасная эволюция контрактов и **нативная поддержка `AvroConfluent` в ClickHouse `ENGINE = Kafka`** — ClickHouse сам ходит в Schema Registry по `schema_id` и декодирует бинарные сообщения напрямую в `DateTime64(3, 'UTC')` и колонки `MergeTree`.

### 3.3. Схема хранения в ClickHouse и изоляция Grafana от сырых событий
- `movie_events_raw` использует `ENGINE = MergeTree()`, `PARTITION BY toYYYYMM(timestamp)` (удобное управление TTL и обрезка старых месяцев) и `ORDER BY (toDate(timestamp), event_type, user_id, timestamp)`:
  - `toDate(timestamp)` на первом месте даёт мгновенное отсечение гранул для дневных агрегаций;
  - `event_type` ускоряет подсчёт `VIEW_STARTED`/`VIEW_FINISHED` и среднего времени досмотра;
  - `user_id` ускоряет `uniqExact` и когортные оконные функции.
- `aggregation-service` записывает результаты расчётов в материализованные витрины ClickHouse (`daily_metrics`, `daily_top_movies`, `retention_cohorts` на `ReplacingMergeTree(computed_at)`).
- **Grafana обращается исключительно к этим витринам** (`FROM cinema.daily_metrics FINAL`, `FROM cinema.retention_cohorts FINAL`, `FROM cinema.daily_top_movies FINAL`), никогда не сканируя миллионы строк `movie_events_raw`.

### 3.4. Выгрузка в MinIO S3 в формате Apache Parquet
- Экспорт читает агрегаты именно из **PostgreSQL** (`daily_aggregates`), чтобы файловый слой Data Lake был согласован с OLTP-витриной.
- Выбран **Apache Parquet** (сжатие Snappy, строгая схема `metric_date`, `metric_name`, `metric_value`, `metadata_json`, `computed_at`) по пути `s3://movie-analytics/daily/YYYY-MM-DD/aggregates.parquet`: колоночный формат, компактный размер, встроенная схема и готовность к чтению в Spark/DuckDB/Trino/ClickHouse.

### 3.5. Реалистичный генератор 14-дневной истории когорт
Чтобы сразу после `docker compose up -d --build` дашборд Grafana (включая Retention D1/D7 и **Retention Cohort Heatmap**) и бакет MinIO содержали богатые, ненулевые данные:
- `movie-service` при старте автоматически генерирует 14 дней истории (`AUTO_SEED_DAYS=14`, по 30 новых пользователей в день с реалистичной кривой возврата на Day 1..Day 7 и строгим соблюдением сессионных инвариантов `VIEW_STARTED` до `VIEW_FINISHED` и строго возрастающим `progress_seconds`).
- `aggregation-service` после прогрева автоматически выполняет 14-дневный backfill в ClickHouse + PostgreSQL и первичную выгрузку Parquet в MinIO.

---

## 4. Быстрый старт

### Требования
- Docker & Docker Compose v2 (для запуска полного стека)
- Python 3.11+ (для локального запуска unit- и integration-тестов)

### Запуск всего стека одной командой

```bash
cd /Users/tyrell/Projects/hse/soa-hw/hw5
make up
# эквивалентно: docker compose up -d --build
```

Подождите ~25–40 секунд, пока контейнеры перейдут в состояние `healthy`, `movie-service` засеет 14 дней когорт, а `aggregation-service` выполнит первичный backfill и S3-экспорт. Проверить статус:

```bash
make ps
```

### Доступные сервисы и порты

| Сервис | URL / Порт | Учётные данные / Назначение |
|--------|------------|-----------------------------|
| **movie-service** | `http://localhost:8085` | HTTP-продюсер событий + генератор когорт |
| **aggregation-service** | `http://localhost:8086` | Агрегатор ClickHouse -> Postgres + S3 Parquet экспортёр |
| **Grafana** | `http://localhost:3005` | `admin` / `admin` — дашборд *Online Cinema Analytics* (открывается домашним экраном) |
| **MinIO Console** | `http://localhost:9011` | `minioadmin` / `minioadmin` — бакет `movie-analytics` |
| **MinIO S3 API** | `http://localhost:9010` | S3-совместимый API (`path-style`) |
| **Schema Registry** | `http://localhost:8091` | REST API схем (`GET /subjects`) |
| **ClickHouse** | `http://localhost:8123` / `9000` | БД `cinema`, пользователь `analytics` / `analytics_password` |
| **PostgreSQL** | `localhost:5435` | БД `cinema_analytics`, пользователь `analytics` / `analytics_password` |
| **Kafka KRaft** | `localhost:29092`, `localhost:29093` | 2 брокера (`kafka-1`, `kafka-2`) |

---

## 5. HTTP API сервисов

### `movie-service` (`:8085`)
- `GET /health` — статус готовности продюсера, ID/версия зарегистрированной Avro-схемы и статус автозаполнения.
- `POST /events` — приём, валидация и публикация одного события в Kafka:
  ```bash
  curl -X POST http://localhost:8085/events \
    -H "Content-Type: application/json" \
    -d '{
      "user_id": "user-42",
      "movie_id": "movie-001",
      "event_type": "VIEW_STARTED",
      "device_type": "TV",
      "session_id": "sess-42-1",
      "progress_seconds": 0
    }'
  ```
- `POST /generator/seed` — ручная генерация исторических когорт (`{"days": 14, "users_per_day": 30, "seed": 42}`).
- `POST /generator/start` / `POST /generator/stop` / `GET /generator/status` — управление фоновым потоковым генератором событий в реальном времени.

### `aggregation-service` (`:8086`)
- `GET /health` — проверка доступности ClickHouse, PostgreSQL и состояния планировщика APScheduler.
- `POST /aggregate?date=YYYY-MM-DD` — ручной расчёт агрегатов за дату (по умолчанию — сегодня UTC).
- `POST /aggregate/backfill?days=14` — пересчёт дневных метрик за последние N дней + полной матрицы `retention_cohorts`.
- `POST /export?date=YYYY-MM-DD` — ручной экспорт дневных агрегатов из PostgreSQL в `s3://movie-analytics/daily/YYYY-MM-DD/aggregates.parquet`.
- `GET /metrics/daily?date=YYYY-MM-DD` — просмотр сохранённых в PostgreSQL метрик и топа фильмов за дату.

---

## 6. Тестирование и проверка отказоустойчивости

```bash
# 1. Быстрые локальные unit-тесты (без Docker: валидация Avro, wire-header,
#    инварианты генератора, SQL-запросы, Postgres upsert, S3-экспорт, аудит Grafana/Compose)
make test-unit

# 2. Проверка синтаксиса Python / JSON / YAML
make lint

# 3. E2E интеграционный тест работающего пайплайна (movie-service -> Kafka -> ClickHouse -> Postgres -> S3)
make test-integration

# 4. Полное пошаговое демо (health, Schema Registry, Kafka describe, отправка события, ClickHouse, backfill, MinIO)
make demo

# 5. Тест отказоустойчивости Kafka (останавливает kafka-2, прогоняет E2E-тест на оставшемся брокере, поднимает kafka-2)
make fault-test

# Остановка и очистка томов
make down
```

---

## 7. Структура проекта

```text
hw5/
├── docker-compose.yml                        # Полный стек (name: soa-hw5) с healthcheck на всех сервисах
├── Makefile                                  # Команды запуска, тестов, backfill, export, demo, fault-test
├── README.md                                 # Документация проекта
├── DEFENSE.md                                # Шпаргалка и Q&A для защиты
├── schemas/
│   └── movie_event.avsc                      # Avro-схема события (subject: movie-events-value)
├── clickhouse/
│   ├── init/01_init.sql                      # Kafka Engine, MergeTree raw, MV, ReplacingMergeTree агрегаты
│   ├── config.d/kafka.xml                    # auto_offset_reset = earliest
│   └── users.d/avro.xml                      # URL Schema Registry для AvroConfluent
├── services/
│   ├── movie-service/                        # Producer + Schema Registry + генератор когорт (порт 8085)
│   │   ├── Dockerfile
│   │   ├── requirements.txt
│   │   └── app/{config,models,avro_wire,producer,generator,main}.py
│   └── aggregation-service/                  # Aggregator + Postgres migrations + S3 Parquet (порт 8086)
│       ├── Dockerfile
│       ├── requirements.txt
│       ├── migrations/001_init.sql
│       └── app/{config,retry,models,clickhouse_repo,postgres_repo,s3_exporter,aggregator,main}.py
├── grafana/
│   ├── provisioning/
│   │   ├── datasources/clickhouse.yml        # Автопровижининг ClickHouse datasource
│   │   └── dashboards/dashboards.yml         # Автозагрузка дашборда
│   └── dashboards/cinema_analytics.json      # Дашборд: Retention Cohort Heatmap + KPI + Top Movies
├── scripts/
│   └── e2e_demo.sh                           # Автоматизированный сценарий демонстрации
└── tests/
    ├── test_unit.py                          # Оффлайн unit-тесты (без Docker)
    └── test_pipeline.py                      # Повторяемый E2E интеграционный тест
```
