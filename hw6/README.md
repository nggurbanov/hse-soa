# SOA HW6 — Умный склад (Smart Warehouse: Kafka + 3-Node Cassandra + DLQ + Avro V1/V2 + Prometheus/Grafana)

Событийно-ориентированная система управления состоянием склада (Event-Driven State Management) на **Python 3.11**, реализующая все 10 критериев задания и все 8 сквозных (E2E) сценариев:

- **Apache Kafka (KRaft)** — топики `warehouse-events` и `warehouse-events-dlq` (по 3 партиции).
- **Confluent Schema Registry + Avro** — схемы V1 и V2 с обратной совместимостью (`BACKWARD`).
- **3-узловой кластер Apache Cassandra 4.1** (`cassandra-1`, `cassandra-2`, `cassandra-3`, `dc1`, `RF=3`, `NetworkTopologyStrategy`) с авто-применением миграций `migrations/001_init.cql`.
- **WMS Producer (`wms-producer`, порт `8087`)** — HTTP API публикации событий V1, V2, raw/invalid (для тестирования DLQ) и независимый экспортёр consumer-group lag.
- **Warehouse Consumer (`warehouse-consumer`, порт `8088`)** — manual-commit Kafka consumer (`warehouse-state-consumer`), детерминированная обработка 8 типов событий, идемпотентность, защита от out-of-order событий, атомарный `LOGGED BATCH`, маршрутизация в DLQ, `/health`, `/metrics` и read-only API инспекции состояния.
- **Prometheus (`9090`) + Grafana (`3006`)** — авто-провижининг datasource, дашборда (4 панели) и Unified Alerting правила `ConsumerLagHigh`.

---

## Быстрый запуск

Поднятие всей инфраструктуры и сервисов одной командой (проект изолирован именем `soa-hw6`):

```bash
docker compose up -d --build
```

> Первый запуск 3-узлового кластера Cassandra занимает ~2–3 минуты: ноды стартуют последовательно (`cassandra-1 -> cassandra-2 -> cassandra-3` через `condition: service_healthy`), чтобы кольцо сформировалось без split-brain, после чего `cassandra-init` автоматически применяет `migrations/001_init.cql`.

### Сервисы и порты

| Компонент | Порт / URL | Назначение |
| --- | --- | --- |
| **WMS Producer** | `http://localhost:8087` | `POST /events/v1`, `POST /events/v2`, `POST /events`, `POST /events/raw`, `GET /schemas`, `GET /health`, `GET /metrics` |
| **Warehouse Consumer** | `http://localhost:8088` | `GET /health`, `GET /metrics`, `GET /inventory/product/{id}`, `GET /inventory/zone/{id}`, `GET /orders/{id}`, `GET /history/{id}`, `POST /debug/consistency-check` |
| **Schema Registry** | `http://localhost:8092` | Хранение Avro-схем (`warehouse-events-value`, версии `1` и `2`, режим `BACKWARD`) |
| **Kafka (KRaft)** | `localhost:9092` | Брокер (внутренний адрес `kafka:29092`), топики `warehouse-events` и `warehouse-events-dlq` (3 партиции) |
| **Cassandra Cluster** | `9042`, `9043`, `9044` | 3 ноды (`cassandra-1`, `cassandra-2`, `cassandra-3`), `dc1`, `RF=3` |
| **Prometheus** | `http://localhost:9090` | Сбор метрик с `warehouse-consumer:8088` и `wms-producer:8087` каждые 5 секунд |
| **Grafana** | `http://localhost:3006` | Авто-дашборд **Smart Warehouse — Kafka Consumer & Cassandra** + алерт `ConsumerLagHigh` (`admin` / `admin`) |

---

## Архитектура

```text
HTTP Client / E2E Demo
   │  POST /events/v1 | /events/v2 | /events/raw
   ▼
┌───────────────────┐  Avro V1/V2 + BACKWARD   ┌─────────────────────┐
│ wms-producer:8087 │ ───────────────────────► │ Schema Registry     │
│ (+ group lag exp) │                          │ (:8092 -> :8081)    │
└─────────┬─────────┘                          └──────────┬──────────┘
          │ produce (key = product_id / order_id)         │ fetch schema by ID
          ▼                                               │
┌────────────────────────────────────┐                    │
│ Kafka: warehouse-events (3 part.)  │                    │
└─────────────────┬──────────────────┘                    │
                  │ manual commit (at-least-once)         │
                  ▼                                       ▼
        ┌─────────────────────────┐  invalid / corrupt  ┌──────────────────────────┐
        │ warehouse-consumer:8088 │ ──────────────────► │ warehouse-events-dlq     │
        │ (/health, /metrics)     │                     └──────────────────────────┘
        └────────────┬────────────┘
                     │ LOGGED BATCH (CL=QUORUM)
                     ▼
        ┌──────────────────────────────────┐     ┌────────────┐     ┌──────────────┐
        │ Cassandra 3-Node Cluster (RF=3)  │     │ Prometheus │ ──► │ Grafana:3006 │
        │ cassandra-1, 2, 3 (dc1 / rack1)  │     │   :9090    │     │ + Lag Alert  │
        └──────────────────────────────────┘     └────────────┘     └──────────────┘
```

---

## Query-Driven модель данных Cassandra (`migrations/001_init.cql`)

Keyspace `warehouse` создан со стратегией `NetworkTopologyStrategy` и `'dc1': 3` (`RF=3`). Все таблицы спроектированы строго под паттерны чтения без `JOIN`:

| Таблица | `PRIMARY KEY` | Паттерн запроса | Обоснование ключей |
| --- | --- | --- | --- |
| `inventory_by_product_zone` | `((product_id), zone_id)` | Остаток товара в зоне / все зоны товара | Partition key `product_id` позволяет за один single-partition запрос (`CL=QUORUM`) прочитать все зоны SKU и точно пересчитать агрегаты `total_available`/`total_reserved`; clustering key `zone_id` даёт `O(1)` доступ к конкретной зоне. |
| `inventory_by_product` | `(product_id)` | Суммарный остаток товара по всему складу | Точечное чтение агрегатов `total_available` и `total_reserved` без scatter-gather по всему кластеру. |
| `inventory_by_zone` | `((zone_id), product_id)` | Все товары в конкретной зоне | Partition key `zone_id` локализует все SKU зоны в одном разделе; clustering key `product_id` сортирует товары внутри зоны. |
| `orders_by_id` | `(order_id)` | Статус и позиции заказа (`ORDER_CREATED`/`ORDER_COMPLETED`) | Точечный доступ к `items_json` и `status` по `order_id`. |
| `processed_events` | `(event_id)` | Проверка дублей (идемпотентность) | `O(1)` проверка `WHERE event_id = ?` перед применением мутаций. |
| `event_history` | `((product_id), event_timestamp, event_id)` (`CLUSTERING ORDER BY (event_timestamp DESC, event_id ASC)`) | Хронологический аудит-лог товара | Последние события товара всегда в начале партиции; хранит `supplier_id` (`null` для V1, значение для V2) и `schema_version`. |
| `consistency_probe` | `(probe_id)` | Живая проверка `ONE` / `QUORUM` / `ALL` | Позволяет тестировать отказоустойчивость кластера без загрязнения складских таблиц. |

### Атомарность денормализованных таблиц (`LOGGED BATCH`)

Каждое событие формирует объект `StateBatchMutation` и применяется одним **`BatchStatement(batch_type=BatchType.LOGGED, consistency_level=ConsistencyLevel.QUORUM)`** ([cassandra_repo.py](services/warehouse-consumer/app/cassandra_repo.py)):
1. `inventory_by_product_zone`
2. `inventory_by_product`
3. `inventory_by_zone`
4. `orders_by_id` (для `ORDER_CREATED` / `ORDER_COMPLETED`)
5. `event_history`
6. `processed_events`

`LOGGED BATCH` записывает мутации в `system.batchlog` координатора перед рассылкой репликам: гарантируется, что либо применятся **все** денормализованные таблицы и маркер `processed_events`, либо не применится ничего.

---

## Обработка 8 типов событий и гарантии надёжности

| Тип события | Изменение состояния |
| --- | --- |
| `PRODUCT_RECEIVED` | `available += qty` в `zone_id`, `total_available += qty`; для V2 сохраняет `supplier_id` в `last_supplier_id` и `event_history` (для V1 — `NULL`). |
| `PRODUCT_SHIPPED` | Проверка `available >= qty`; `available -= qty`, `total_available -= qty`. |
| `PRODUCT_MOVED` | Проверка `zone_id != to_zone_id` и `src.available >= qty`; `src.available -= qty`, `dst.available += qty`; `total_available` не меняется. |
| `PRODUCT_RESERVED` | Проверка `available >= qty`; `available -= qty`, `reserved += qty` (в зоне и в агрегате товара). |
| `PRODUCT_RELEASED` | Проверка `reserved >= qty`; `reserved -= qty`, `available += qty`. |
| `INVENTORY_COUNTED` | `available = counted_quantity` (`>= 0`); `total_available` корректируется на `(counted_quantity - old_available)`. |
| `ORDER_CREATED` | Создаёт запись в `orders_by_id` (`status='CREATED'`, `items_json`) и атомарно резервирует все позиции заказа (`available -= qty`, `reserved += qty`). |
| `ORDER_COMPLETED` | Читает заказ из `orders_by_id`, переводит в `status='COMPLETED'` и списывает `reserved -= qty` по каждой позиции (`available` не меняется!). |

### Гарантии consumer (`warehouse-consumer`)

1. **At-Least-Once (manual commit):** `enable.auto.commit=False`, `group.id=warehouse-state-consumer`. Синхронный `consumer.commit(message=msg, asynchronous=False)` вызывается **строго после** успешного `LOGGED BATCH` в Cassandra (или после успешной записи в `warehouse-events-dlq`). Если Cassandra недоступна после исчерпания ретраев, offset **не коммитится**, курсор партиции откатывается через `consumer.seek(...)` и сообщение будет обработано повторно.
2. **Идемпотентность:** Перед вычислением мутаций выполняется `SELECT event_id FROM processed_events WHERE event_id = ?` (`CL=QUORUM`). Дубликат пропускается без изменения остатков, offset коммитится. Запись в `processed_events` включена в тот же `LOGGED BATCH`, что и обновление остатков.
3. **События вне порядка (Out-of-Order — Timestamp Comparison):** Входящий `event.timestamp` (нормализованный в UTC с точностью до миллисекунд Cassandra) сравнивается с `last_event_timestamp` для `(product_id, zone_id)` (и `orders_by_id`). Если `event.timestamp < last_event_timestamp`, устаревшее событие игнорируется (не перезаписывает более свежее состояние), пишется `WARNING` в лог, offset коммитится.
4. **Dead Letter Queue (`warehouse-events-dlq`):** Ошибки валидации (`quantity <= 0`, отрицательный `counted_quantity`, отсутствующие поля, неизвестный `event_type`, нехватка остатка/резерва, несуществующий заказ) и ошибки Avro-десериализации никогда не роняют consumer — формируется JSON-конверт:
   ```json
   {
     "original_event": { "...": "..." },
     "error_reason": "Invalid quantity: -5 (must be > 0)",
     "error_code": "VALIDATION_ERROR",
     "failed_at": "2026-04-01T13:00:00Z",
     "kafka_metadata": {
       "partition": 2,
       "offset": 101
     }
   }
   ```
   После успешного `flush()` в `warehouse-events-dlq` offset коммитится, и consumer продолжает обработку следующих валидных событий.

---

## Кластер Cassandra (3 ноды) и обоснование Consistency Levels

Кластер состоит из 3 нод (`cassandra-1`, `cassandra-2`, `cassandra-3`) в `dc1` с `RF=3`.

- **Выбор проекта:** `Write CL = QUORUM` (`W = 2`), `Read CL = QUORUM` (`R = 2`).
- **Почему `QUORUM` + `QUORUM`:** Выполняется условие строгой консистентности **$W + R > N$** ($2 + 2 = 4 > 3$). Поскольку stateful-consumer выполняет read-modify-write остатков и проверяет `processed_events` / `last_event_timestamp`, чтение устаревшей реплики привело бы к потере обновлений или ложному срабатыванию дублей/out-of-order. При этом кластер сохраняет полную работоспособность при отказе **1 из 3 нод** (`docker compose stop cassandra-2`).

| Consistency Level (`RF=3`) | Минимум живых нод | Отказоустойчивость | Консистентность (с `W=QUORUM`) | Латентность |
| --- | --- | --- | --- | --- |
| **`ONE`** | 1 | Выдерживает падение 2 нод | Eventual ($1 + 2 = 3 \not> 3$): возможны устаревшие чтения до завершения репликации | Минимальная |
| **`QUORUM`** *(выбран)* | 2 | Выдерживает падение **1 ноды** | **Strong** ($2 + 2 = 4 > 3$): гарантированно актуальное состояние склада | Средняя |
| **`ALL`** | 3 | **Нет** (при падении 1 ноды — `Unavailable`) | Максимальная | Максимальная |

### Живая проверка `ONE` vs `QUORUM` vs `ALL`

```bash
# Проверка статуса 3 нод
docker compose exec cassandra-1 nodetool status

# Остановить 1 ноду и проверить уровни консистентности
docker compose stop cassandra-2
docker compose exec warehouse-consumer python /app/scripts/check_cl.py
# Или через HTTP:
curl -s -X POST http://localhost:8088/debug/consistency-check | python3 -m json.tool

# Вернуть ноду в кластер
docker compose start cassandra-2
```

---

## Мониторинг, Health и Consumer Lag Alert

- **`GET http://localhost:8088/health`**: возвращает `200 OK`, только если одновременно доступны Kafka и Cassandra (`SELECT now() FROM system.local`). При отказе любой из зависимостей — `503 Service Unavailable`.
- **`GET http://localhost:8088/metrics`** (Prometheus):
  - `consumer_lag{partition="..."}` (Gauge)
  - `events_processed_total{event_type="..."}` (Counter)
  - `event_processing_duration_seconds` (Histogram)
  - `cassandra_write_errors_total` (Counter)
  - дополнительно: `dlq_events_total{error_code="..."}`, `events_skipped_total{reason="..."}`
- **Надёжность алерта при остановке consumer (Сценарий 7):** Когда в E2E-сценарии 7 контейнер `warehouse-consumer` останавливается (`docker compose stop warehouse-consumer`), его `/metrics` становится недоступным. Поэтому сервис `wms-producer:8087/metrics` дополнительно опрашивает high watermarks и committed offsets группы `warehouse-state-consumer` напрямую у брокера Kafka каждые 5с и публикует `kafka_consumer_group_lag{group="warehouse-state-consumer",partition="..."}`. Дашборд Grafana (`http://localhost:3006`) и правило алерта **`ConsumerLagHigh`** (`lag > 5` в течение `10s`) объединяют обе метрики, поэтому график lag и алерт гарантированно срабатывают при остановке consumer.

---

## Эволюция схем Avro (V1 → V2, BACKWARD Compatibility)

### Стратегия совместимости

Для субъекта `warehouse-events-value` в Schema Registry (`http://localhost:8092`) настроена стратегия **`BACKWARD`**:
- **V1 ([schemas/warehouse_event_v1.avsc](schemas/warehouse_event_v1.avsc)):** базовые поля события без `supplier_id`.
- **V2 ([schemas/warehouse_event_v2.avsc](schemas/warehouse_event_v2.avsc)):** добавлено опциональное поле:
  ```json
  {"name": "supplier_id", "type": ["null", "string"], "default": null}
  ```

При запуске `wms-producer` регистрирует V1 (версия `1`), устанавливает режим `BACKWARD`, проверяет совместимость V2 и регистрирует V2 (версия `2`). Consumer извлекает 4-байтный `schema_id` из заголовка **Confluent Wire Format** (`0x00` + `schema_id` + Avro payload), определяет версию схемы и явно обрабатывает оба формата в одном топике:
- V1 → `schema_version = 1`, `supplier_id = NULL` в Cassandra;
- V2 → `schema_version = 2`, `supplier_id = "SUP-001"` сохраняется в `event_history`, `inventory_by_product_zone.last_supplier_id` и `inventory_by_zone.last_supplier_id`.

### Пошаговая инструкция по добавлению новой версии схемы (V3)

1. **Создать `schemas/warehouse_event_v3.avsc`**, добавив новое поле строго в формате union с дефолтом, например:
   ```json
   {"name": "warehouse_id", "type": ["null", "string"], "default": null}
   ```
   *(Нельзя удалять обязательные поля без default, переименовывать поля или несовместимо менять их типы.)*
2. **Проверить `BACKWARD` совместимость** перед регистрацией:
   ```bash
   curl -s -X POST http://localhost:8092/compatibility/subjects/warehouse-events-value/versions/latest \
     -H "Content-Type: application/vnd.schemaregistry.v1+json" \
     -d "{\"schema\": $(python3 -c 'import json; print(json.dumps(open("schemas/warehouse_event_v3.avsc").read()))')}"
   ```
   Убедиться, что ответ содержит `{"is_compatible": true}`.
3. **Зарегистрировать V3 в Schema Registry:**
   ```bash
   curl -s -X POST http://localhost:8092/subjects/warehouse-events-value/versions \
     -H "Content-Type: application/vnd.schemaregistry.v1+json" \
     -d "{\"schema\": $(python3 -c 'import json; print(json.dumps(open("schemas/warehouse_event_v3.avsc").read()))')}"
   ```
4. **Применить миграцию Cassandra (`migrations/002_add_v3_field.cql`):**
   ```sql
   ALTER TABLE warehouse.event_history ADD warehouse_id text;
   ```
5. **Обновить `warehouse-consumer` первым (правило `BACKWARD`):** добавить чтение нового поля с fallback на `None` для V1/V2 и развернуть consumer.
6. **Обновить `wms-producer` вторым:** начать публикацию событий V3. Старые события V1 и V2 из того же топика продолжат корректно обрабатываться без простоя.

---

## Тестирование и демонстрация

### 1. Офлайн unit-тесты (без Docker и внешних бинарных зависимостей)

```bash
python3 -m unittest discover -s tests -v
```

Покрывают все 8 типов событий, идемпотентность, атомарную согласованность 3 денормализованных таблиц, out-of-order защиту по timestamp, DLQ-конверт и продолжение обработки, отсутствие коммита при падении Cassandra, `/health` (`200` vs `503`), точные имена Prometheus-метрик, обратную совместимость V1/V2 и расчёт lag.

### 2. Полная E2E-демонстрация всех 8 сценариев (с запущенным `docker compose up -d --build`)

```bash
./scripts/e2e_demo.sh
```

Проверка зарегистрированных схем в Schema Registry:

```bash
curl -s http://localhost:8092/subjects/warehouse-events-value/versions
curl -s http://localhost:8092/config/warehouse-events-value
```
