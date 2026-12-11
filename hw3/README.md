# SOA Homework 3 — Система бронирования авиабилетов (gRPC + Redis Sentinel + Retry + Circuit Breaker)

Микросервисная система бронирования авиабилетов, состоящая из двух независимых сервисов (**Booking Service** и **Flight Service**), взаимодействующих по **gRPC**, с изолированными базами данных PostgreSQL (строгая 3НФ), высокодоступным кэшем **Redis Sentinel** (Cache-Aside + инвалидация), межсервисной аутентификацией по API-ключу, клиентским **Retry** с экспоненциальным backoff и **Circuit Breaker** на уровне gRPC-интерцепторов.

---

## Архитектура системы

```mermaid
flowchart LR
    Client["HTTP Client (REST)"] -->|"HTTP :8083"| Booking["Booking Service (Go / chi)"]
    Booking -->|"SQL :5432 (host :5433)"| BookingDB[("booking-db\nPostgreSQL 16")]

    subgraph Chain["gRPC Client Interceptor Chain"]
        CB["1. Circuit Breaker\nCLOSED / OPEN / HALF_OPEN"] --> Retry["2. Retry\nmax 3, 100/200/400ms"] --> AuthC["3. API Key Auth\nx-api-key"]
    end

    Booking --> CB
    AuthC -->|"gRPC :50051"| AuthS["Server Auth Interceptor\nx-api-key"]
    AuthS --> Flight["Flight Service (Go / gRPC)"]
    Flight -->|"SQL :5432 (host :5434)"| FlightDB[("flight-db\nPostgreSQL 16")]
    Flight -->|"Sentinel FailoverClient\n:26379 (mymaster)"| Sentinel["Redis Sentinel\n:26379"]
    Sentinel -.->|"monitors & promotes"| RMaster[("redis-master\n:6379")]
    RMaster -->|"async replication"| RReplica[("redis-replica")]
    Flight -->|"Cache-Aside\nGET/SET/SCAN+DEL"| RMaster
```

### Сервисы и порты (`docker-compose.yml`, проект `soa-hw3`)

| Компонент | Назначение | Порт на хосте | Внутренний порт |
|---|---|---:|---:|
| `booking-service` | Публичный REST API бронирования | `8083` | `8083` |
| `flight-service` | Внутренний gRPC API рейсов и резерваций | `50051` | `50051` |
| `booking-db` | PostgreSQL 16 (БД Booking Service) | `5433` | `5432` |
| `flight-db` | PostgreSQL 16 (БД Flight Service) | `5434` | `5432` |
| `redis-master` | Основной узел Redis 7 | `6379` | `6379` |
| `redis-replica` | Реплика Redis 7 (`replicaof redis-master 6379`) | — | `6379` |
| `redis-sentinel` | Redis Sentinel HA (группа `mymaster`, quorum `1`) | `26379` | `26379` |

---

## Схема данных (строгая 3НФ, Database-per-Service)

Исходник диаграммы: [`docs/er-diagram.puml`](docs/er-diagram.puml) · Вектор: [`docs/er-diagram.svg`](docs/er-diagram.svg) · Растр: [`docs/er-diagram.png`](docs/er-diagram.png)

![ER Diagram — Strict 3NF](docs/er-diagram.svg)

### Ключевые особенности 3НФ и ограничений целостности

- **`flight-db`**:
  - `airlines(code PK, name, created_at)` и `airports(iata_code PK, name, city, country, timezone, created_at)` исключают транзитивные зависимости атрибутов авиакомпаний и аэропортов от `flights.id`.
  - `flights`:
    - `departure_date DATE GENERATED ALWAYS AS ((departure_time AT TIME ZONE 'UTC')::date) STORED` — автоматически поддерживаемая PostgreSQL дата вылета в UTC без аномалий обновления.
    - `UNIQUE (flight_number, departure_date)` — естественный ключ уникальности рейса в конкретный день.
    - `CHECK (total_seats > 0)`, `CHECK (available_seats >= 0 AND available_seats <= total_seats)`, `CHECK (price_minor > 0)`, `CHECK (origin_iata <> destination_iata)`, `CHECK (arrival_time > departure_time)`.
  - `seat_reservations`:
    - `booking_id UUID NOT NULL UNIQUE` — ключ идемпотентности резерваций.
    - `CHECK (seat_count > 0)`, `status IN ('ACTIVE', 'RELEASED', 'EXPIRED')`.
- **`booking-db`**:
  - `bookings`: изолирована от `flight-db` (нет межсервисных FK).
  - `total_price_minor` фиксирует снимок стоимости бронирования на момент создания (`seat_count * price_minor`); цена за единицу в `bookings` не дублируется, чтобы не нарушать 3НФ.
  - `passenger_name` и `passenger_email` относятся к конкретному бронированию (один пользователь может оформлять билеты для разных пассажиров), поэтому не имеют транзитивной зависимости от `user_id`.
- **Автоматические миграции**: оба сервиса применяют встроенные (`go:embed`) SQL-миграции при старте под PostgreSQL advisory lock (`pg_advisory_lock`) с таблицей `schema_migrations`.

### Предзаполненные рейсы (Seed Data)

| Flight ID | Рейс | Маршрут | Вылет (UTC) | Места | Цена (коп.) | Статус | Назначение |
|---|---|---|---|---:|---:|---|---|
| `11111111-1111-1111-1111-111111111101` | `SU-1001` | `SVO -> LED` | `2026-06-15 08:00` | `150` | `550000` | `SCHEDULED` | Основной демо-рейс |
| `11111111-1111-1111-1111-111111111102` | `S7-1024` | `SVO -> LED` | `2026-06-15 14:30` | `120` | `490000` | `SCHEDULED` | Поиск нескольких рейсов |
| `11111111-1111-1111-1111-111111111103` | `DP-201` | `VKO -> LED` | `2026-06-15 10:15` | `189` | `320000` | `SCHEDULED` | Альтернативный аэропорт |
| `11111111-1111-1111-1111-111111111104` | `SU-1122` | `SVO -> AER` | `2026-06-16 07:00` | `180` | `890000` | `SCHEDULED` | Направление Сочи |
| `11111111-1111-1111-1111-111111111105` | `U6-305` | `SVO -> AER` | `2026-06-16 18:00` | **`3`** | `760000` | `SCHEDULED` | Демо `RESOURCE_EXHAUSTED` |
| `11111111-1111-1111-1111-111111111106` | `SU-1270` | `SVO -> KZN` | `2026-06-17 12:00` | `100` | `420000` | `SCHEDULED` | Направление Казань |
| `11111111-1111-1111-1111-111111111107` | `DP-999` | `SVO -> LED` | `2026-06-15 22:00` | `180` | `290000` | `CANCELLED` | Проверка фильтра `SCHEDULED` |

---

## gRPC-контракт и кодогенерация

Контракт описан в [`proto/flight/v1/flight.proto`](proto/flight/v1/flight.proto) с использованием `google.protobuf.Timestamp`, перечислений `FlightStatus` / `ReservationStatus` и документированных кодов ошибок:

| RPC-метод | Описание | Кэш / Мутация |
|---|---|---|
| `SearchFlights` | Поиск `SCHEDULED`-рейсов по `origin`, `destination` и опциональной UTC-дате | Cache-Aside (`search:{origin}:{destination}:{date}`) |
| `GetFlight` | Получение рейса по UUID | Cache-Aside (`flight:{id}`) |
| `ReserveSeats` | Атомарное резервирование мест (`SELECT ... FOR UPDATE`), идемпотентно по `booking_id` | Инвалидация `flight:{id}` + `search:{origin}:{destination}:*` |
| `ReleaseReservation` | Атомарный возврат мест (`ACTIVE -> RELEASED`), идемпотентно по `booking_id` | Инвалидация `flight:{id}` + `search:{origin}:{destination}:*` |
| `UpdateFlight` | Обновление цены (`price_minor`) и/или статуса (`status`) рейса | Инвалидация `flight:{id}` + `search:{origin}:{destination}:*` |

Кодогенерация воспроизводится локально через `make generate` (использует `protoc` + `protoc-gen-go` + `protoc-gen-go-grpc`) и автоматически выполняется на этапе сборки внутри обоих `Dockerfile`.

---

## REST API Booking Service (`:8083`)

| Метод и путь | Описание | Успешный ответ |
|---|---|---|
| `GET /health` | Проверка состояния Booking Service, `booking-db` и текущего состояния Circuit Breaker | `200 OK` |
| `GET /flights?origin=SVO&destination=LED&date=2026-06-15` | Поиск `SCHEDULED`-рейсов (параметр `date` опционален) | `200 OK` |
| `GET /flights/{id}` | Информация о рейсе по UUID | `200 OK` |
| `PATCH /flights/{id}` | Обновление цены/статуса рейса (вызов `UpdateFlight` для демо инвалидации кэша) | `200 OK` |
| `POST /bookings` | Создание бронирования (`GetFlight` -> `ReserveSeats` -> `INSERT` + компенсация при сбое БД) | `201 Created` |
| `GET /bookings/{id}` | Получение бронирования по UUID | `200 OK` |
| `POST /bookings/{id}/cancel` | Отмена бронирования (`ReleaseReservation` -> `CANCELLED`) | `200 OK` |
| `GET /bookings?user_id=...` | Список бронирований пользователя | `200 OK` |

### Маппинг gRPC-кодов в HTTP

| Источник / gRPC-код | HTTP-статус | Код ответа |
|---|---:|---|
| `ErrCircuitOpen` (Circuit Breaker `OPEN`) | `503 Service Unavailable` | `CIRCUIT_BREAKER_OPEN` |
| `UNAVAILABLE`, `DEADLINE_EXCEEDED` | `503 Service Unavailable` | `SERVICE_UNAVAILABLE` |
| `INVALID_ARGUMENT` | `400 Bad Request` | `INVALID_ARGUMENT` |
| `NOT_FOUND` | `404 Not Found` | `NOT_FOUND` |
| `RESOURCE_EXHAUSTED` | `409 Conflict` | `INSUFFICIENT_SEATS` |
| `FAILED_PRECONDITION` | `409 Conflict` | `FAILED_PRECONDITION` |
| `UNAUTHENTICATED`, `PERMISSION_DENIED` | `502 Bad Gateway` | `UPSTREAM_AUTH_ERROR` |

---

## Механизмы надёжности, безопасности и кэширования

1. **Межсервисная аутентификация (`x-api-key`)**:
   - Booking Service прикрепляет метаданные `x-api-key` в клиентском `APIKeyUnaryClientInterceptor`.
   - Flight Service проверяет ключ в серверном `APIKeyUnaryServerInterceptor` через `subtle.ConstantTimeCompare` для всех методов `FlightService` (при отсутствии/ошибке возвращает `codes.Unauthenticated`).
2. **Redis Cache-Aside + Redis Sentinel HA**:
   - Клиент `go-redis/v9` (`redis.NewFailoverClient`) подключается к `redis-sentinel:26379` (группа `mymaster`), с fallback на single-node через `REDIS_ADDR`.
   - В [`config/sentinel.conf`](config/sentinel.conf) включены `sentinel resolve-hostnames yes` и `sentinel announce-hostnames yes` для корректной работы по DNS-именам Docker.
   - Ключи `flight:{id}` и `search:{origin}:{destination}:{date}` (TTL по умолчанию `5m`, задаётся через `REDIS_CACHE_TTL`), явные логи `cache_hit` / `cache_miss` / `cache_invalidated` / `cache_error`.
   - Инвалидация выполняется после коммита в `ReserveSeats`, `ReleaseReservation` и `UpdateFlight` через `SCAN` + `DEL`.
   - При недоступности Redis сервис автоматически выполняет graceful fallback к PostgreSQL без падения запросов.
3. **Клиентский Retry (`RetryUnaryClientInterceptor`)**:
   - До 3 попыток (`GRPC_RETRY_MAX_ATTEMPTS=3`), экспоненциальный backoff `100ms`, `200ms`, `400ms` (`GRPC_RETRY_INITIAL_BACKOFF=100ms`, `GRPC_RETRY_BACKOFF_MULTIPLIER=2.0`).
   - Повторы выполняются **только** при `Unavailable` и `DeadlineExceeded`; никогда не повторяются `InvalidArgument`, `NotFound`, `ResourceExhausted`, `Unauthenticated`, `FailedPrecondition` и `ErrCircuitOpen`.
4. **Circuit Breaker (`CircuitBreaker.UnaryClientInterceptor`)**:
   - Реализован строго как `grpc.UnaryClientInterceptor` в цепочке **`CircuitBreaker -> Retry -> Auth`**.
   - Конечный автомат `CLOSED -> OPEN -> HALF_OPEN -> CLOSED/OPEN`, скользящее окно `CB_WINDOW_SIZE=60s`, порог `CB_FAILURE_THRESHOLD=5`, таймаут `CB_OPEN_TIMEOUT=15s`.
   - Учитывает **только** ошибки доступности (`Unavailable`, `DeadlineExceeded`, `Internal`, `Unknown`), игнорируя бизнес-ошибки.
   - При `OPEN` мгновенно возвращает `ErrCircuitOpen` без вызова Flight Service (REST API отдаёт `503 Service Unavailable`). Все переходы логируются событием `circuit_breaker_state_changed`.

---

## Быстрый старт и проверка

### Запуск в Docker Compose

```bash
docker compose up --build -d
docker compose ps
```

### Автоматическая E2E-демонстрация

```bash
# Базовый прогон (поиск, кэш, бронирование, overbooking 409, отмена, UpdateFlight invalidation)
./scripts/e2e_demo.sh

# Полный прогон включая chaos-сценарии (Redis Sentinel failover + Circuit Breaker OPEN/HALF_OPEN/CLOSED)
./scripts/e2e_demo.sh --with-chaos
```

### Локальная разработка, кодогенерация и тесты

```bash
make generate   # генерация Go-стабов из proto/flight/v1/flight.proto через protoc
make vet        # go vet ./...
make test       # go test -v -race ./...
make build      # go build ./...
```

### Переменные окружения

| Переменная | Сервис | Значение по умолчанию | Описание |
|---|---|---|---|
| `PORT` | booking | `8083` | HTTP-порт Booking Service |
| `GRPC_PORT` | flight | `50051` | gRPC-порт Flight Service |
| `DATABASE_URL` | оба | см. `docker-compose.yml` | Строка подключения к PostgreSQL |
| `FLIGHT_SERVICE_ADDR` | booking | `localhost:50051` | Адрес Flight Service |
| `GRPC_API_KEY` | оба | `hw3-super-secret-api-key` | Общий межсервисный API-ключ (`x-api-key`) |
| `REDIS_SENTINEL_ADDRS` | flight | `redis-sentinel:26379` | Список адресов Redis Sentinel через запятую |
| `REDIS_MASTER_NAME` | flight | `mymaster` | Имя master-группы Sentinel |
| `REDIS_ADDR` | flight | `""` | Fallback-адрес одиночного Redis |
| `REDIS_CACHE_TTL` | flight | `5m` | TTL кэшируемых записей |
| `GRPC_CALL_TIMEOUT` | booking | `2s` | Таймаут одной gRPC-попытки |
| `GRPC_RETRY_MAX_ATTEMPTS` | booking | `3` | Максимум попыток вызова |
| `GRPC_RETRY_INITIAL_BACKOFF` | booking | `100ms` | Начальная задержка экспоненциального backoff |
| `GRPC_RETRY_BACKOFF_MULTIPLIER` | booking | `2.0` | Множитель backoff (`100ms`, `200ms`, `400ms`) |
| `CB_FAILURE_THRESHOLD` | booking | `5` | Порог сбоев для перехода `CLOSED -> OPEN` |
| `CB_OPEN_TIMEOUT` | booking | `15s` | Длительность состояния `OPEN` до пробы `HALF_OPEN` |
| `CB_WINDOW_SIZE` | booking | `60s` | Скользящее окно подсчёта сбоев |
