# ДЗ 2 — Marketplace: OpenAPI + CRUD (SOA)

Сервис маркетплейса, реализованный по подходу **OpenAPI-first** на Go с контрактной кодогенерацией, валидацией запросов до бизнес-логики, транзакционным управлением заказами и промокодами в PostgreSQL, миграциями Flyway, структурированным JSON-логированием, JWT-аутентификацией со stateful-ротацией refresh-токенов и ролевой моделью доступа (RBAC).

---

## Технологический стек

| Компонент | Технология |
|-----------|------------|
| Язык и HTTP-роутер | Go 1.24, `go-chi/chi/v5` |
| Контракт и кодогенерация | OpenAPI 3.0.3 (`api/openapi/marketplace.yaml`), `oapi-codegen/v2` (`StrictServerInterface` + `models` + `embedded-spec`) |
| Валидация по контракту | `getkin/kin-openapi` (`openapi3filter.ValidateRequest`) |
| База данных и драйвер | PostgreSQL 16 (`postgres:16-alpine`), `jackc/pgx/v5` (`pgxpool`) |
| Денежная арифметика | `NUMERIC(12,2)` в PostgreSQL + `shopspring/decimal` в Go |
| Миграции БД | Flyway 10 (`flyway/flyway:10`, отдельный init-контейнер) |
| Аутентификация | JWT HS256 (`golang-jwt/jwt/v5`), `bcrypt`, stateful `refresh_tokens` (SHA-256) |
| Логирование | `log/slog` (структурированный JSON) |
| Инфраструктура | Multi-stage `Dockerfile`, `docker-compose.yml` (`name: soa-hw2`) |

---

## Структура проекта

```text
hw2/
├── api/openapi/
│   ├── marketplace.yaml          # Единственный источник правды OpenAPI 3.0.3
│   ├── oapi-codegen.yaml         # Конфигурация генератора (chi + strict-server + models + embedded-spec)
│   └── embed.go                  # //go:generate + embed спецификации
├── cmd/server/main.go            # Точка входа, DI, graceful shutdown
├── internal/
│   ├── auth/                     # JWTManager (access/refresh), Context RequestMeta, матрица RBAC
│   ├── config/                   # Загрузка конфигурации из переменных окружения
│   ├── domain/                   # Доменные модели, расчёт промокодов, конечный автомат заказов, AppError
│   ├── generated/                # Сгенерированный код (в .gitignore и .dockerignore!)
│   ├── handler/                  # Реализация generated.StrictServerInterface (0 ручных HTTP DTO) + Chi router
│   ├── middleware/               # JSON-логирование с маскированием, JWT Auth + RBAC, OpenAPI-валидация
│   ├── repository/               # PostgreSQL-репозитории (pgxpool, WithinTx, SELECT ... FOR UPDATE)
│   └── service/                  # Бизнес-логика Auth, Product, PromoCode, Order
├── migrations/
│   └── V1__init.sql              # Flyway-миграция: 7 таблиц, индексы, CHECK-ограничения, триггеры updated_at
├── scripts/
│   └── e2e_demo.sh               # Полный E2E-прогон (happy path + все edge cases) + SQL-запросы для psql
├── Dockerfile                    # Multi-stage: oapi-codegen + go build -> alpine runtime с HEALTHCHECK
├── docker-compose.yml            # postgres:16-alpine + flyway:10 (init) + app (порт 8082)
├── Makefile                      # generate, build, test, vet, up, down, clean
├── README.md                     # Документация проекта
└── DEFENSE.md                    # Шпаргалка к защите (решения, Q&A, live-демо)
```

---

## Покрытие всех 10 критериев задания (10 / 10)

### 1. OpenAPI-спецификация CRUD (1 балл)
Спецификация [`api/openapi/marketplace.yaml`](api/openapi/marketplace.yaml) описывает полный CRUD для `Product` и все бизнес-эндпоинты:
- `POST /products` — создание товара (`201 Created`)
- `GET /products/{id}` — получение товара по UUID (`200 OK`, `404 PRODUCT_NOT_FOUND`)
- `GET /products` — пагинация (`page` с `0`, `size` default `20`, max `100`) и фильтрация по `status` (enum) и `category` (точное совпадение); ответ `ProductPageResponse` содержит `items`, `totalElements`, `page`, `size`
- `PUT /products/{id}` — обновление товара (`200 OK`)
- `DELETE /products/{id}` — мягкое удаление (`status = ARCHIVED`, `200 OK`)

### 2. Описание схем данных в OpenAPI (1 балл)
- Раздельные схемы `ProductCreate`, `ProductUpdate`, `ProductResponse`, `ProductPageResponse`.
- Явно заданы `format` (`uuid`, `double`, `date-time`, `email`), `enum` (`ProductStatus`, `OrderStatus`, `DiscountType`, `UserRole`, `ErrorCode`), `nullable: true` (для `description`, `promo_code`, `promo_code_id`, `details`) и массивы `required`.
- Поля `id`, `seller_id`, `created_at`, `updated_at` присутствуют только в ответах (`ProductResponse`).

### 3. Кодогенерация из OpenAPI (1 балл)
- Воспроизводится одной командой: `make generate` (или `go generate ./...`).
- Директория `internal/generated/` добавлена в `.gitignore` и `.dockerignore` и **генерируется заново на этапе сборки** в `Dockerfile`.
- Все HTTP-хэндлеры реализуют сгенерированный `generated.StrictServerInterface` и используют исключительно сгенерированные DTO — **ручных HTTP DTO нет**.

### 4. PostgreSQL + Flyway + базовый CRUD (1 балл)
- Миграция [`migrations/V1__init.sql`](migrations/V1__init.sql) применяется контейнером `flyway/flyway:10`; сервис `app` стартует строго после `flyway: condition: service_completed_successfully`.
- Созданы индексы, включая `idx_products_status` на `products(status)`, `idx_products_category`, `idx_products_seller_id`, `idx_orders_user_id_status`, `idx_user_operations_user_type_created`.
- `created_at` выставляется через `DEFAULT NOW()`, `updated_at` автоматически обновляется PostgreSQL-триггером `set_updated_at()`.
- `DELETE /products/{id}` переводит статус товара в `ARCHIVED` без физического удаления строки.

### 5. Контрактная обработка ошибок (1 балл)
Единый контракт `ErrorResponse`: `{ "error_code": "...", "message": "...", "details": { ... } }`.

| `error_code` | HTTP | Когда возвращается |
|---|---|---|
| `PRODUCT_NOT_FOUND` | `404` | Товар не найден по UUID |
| `PRODUCT_INACTIVE` | `409` | Попытка заказать товар со статусом `INACTIVE` или `ARCHIVED` |
| `ORDER_NOT_FOUND` | `404` | Заказ не найден по UUID |
| `ORDER_LIMIT_EXCEEDED` | `429` | Превышена частота `CREATE_ORDER` / `UPDATE_ORDER` (окно `ORDER_RATE_LIMIT_MINUTES`) |
| `ORDER_HAS_ACTIVE` | `409` | У пользователя уже есть заказ в статусе `CREATED` или `PAYMENT_PENDING` |
| `INVALID_STATE_TRANSITION` | `409` | Нарушение графа переходов состояний заказа |
| `INSUFFICIENT_STOCK` | `409` | Недостаточно остатка; в `details.items` перечислены все проблемные позиции (`product_id`, `requested`, `available`) |
| `PROMO_CODE_INVALID` | `422` | Промокод не найден, неактивен, исчерпан (`current_uses >= max_uses`) или вне `[valid_from, valid_until]` |
| `PROMO_CODE_MIN_AMOUNT` | `422` | Сумма заказа ниже `min_order_amount` промокода |
| `ORDER_OWNERSHIP_VIOLATION` | `403` | Доступ пользователя `USER` к чужому заказу |
| `VALIDATION_ERROR` | `400` | Нарушение OpenAPI-контракта (поля, форматы, диапазоны, регулярки) |
| `TOKEN_EXPIRED` | `401` | Просроченный JWT access-токен |
| `TOKEN_INVALID` | `401` | Отсутствующий, повреждённый или неверный JWT access-токен |
| `REFRESH_TOKEN_INVALID` | `401` | Невалидный, истёкший или уже отозванный refresh-токен |
| `ACCESS_DENIED` | `403` | Недостаточно прав роли или попытка `SELLER` изменить чужой товар |
| `INVALID_CREDENTIALS` | `401` | Неверный email или пароль при логине |
| `USER_ALREADY_EXISTS` | `409` | Повторная регистрация с тем же email |
| `PROMO_CODE_ALREADY_EXISTS` | `409` | Дубликат кода промоакции |

### 6. Контрактная валидация входных данных (1 балл)
Middleware `internal/middleware/validation.go` проверяет path/query-параметры, заголовки и JSON-тело через `kin-openapi` по встроенной OpenAPI-спецификации **до попадания в хэндлеры и сервисы**:
- `name`: `minLength: 1`, `maxLength: 255`
- `description`: `maxLength: 4000`, `nullable: true`
- `price`: `minimum: 0.01`
- `stock`: `minimum: 0`
- `category`: `minLength: 1`, `maxLength: 100`
- `items`: `minItems: 1`, `maxItems: 50`
- `quantity`: `minimum: 1`, `maximum: 999`
- `promo_code`: `pattern: ^[A-Z0-9_]{4,20}$`
- Форматы `uuid`, `email`, `date-time`, пагинация `page >= 0`, `1 <= size <= 100`.
- В ответе `400 VALIDATION_ERROR` возвращается массив `details.errors` с точным `field` (включая вложенные пути вроде `items[0].quantity`) и `reason`.

### 7. Сложная бизнес-логика заказов (1 балл)
- **Конечный автомат статусов**:
  ```text
  CREATED -> PAYMENT_PENDING -> PAID -> SHIPPED -> COMPLETED
     \             \
      +-------------+-> CANCELED
  ```
- **Транзакционность и защита от гонок/deadlock**: все мутации заказа (`POST /orders`, `PUT /orders/{id}`, `POST /orders/{id}/cancel`, `POST /orders/{id}/status`) выполняются в одной ACID-транзакции с фиксированным глобальным порядком блокировок `SELECT ... FOR UPDATE`: `users -> orders -> products (ORDER BY id ASC) -> promo_codes`.
- **`POST /orders`**: проверка лимита `CREATE_ORDER` -> проверка отсутствия активного заказа -> проверка существования и статуса `ACTIVE` -> проверка остатков по всем позициям сразу -> резервирование стока -> снапшот `price_at_order` -> расчёт скидки промокода -> запись в `user_operations` -> `status = CREATED`.
- **Правило скидок промокодов**:
  - `PERCENTAGE`: `subtotal * discount_value / 100`; если `discount_value > 70` (скидка превышает 70% суммы), скидка обнуляется (`0`, итог = 100% суммы).
  - `FIXED_AMOUNT`: `min(discount_value, subtotal)`.
- **`PUT /orders/{id}`**: проверка владельца -> проверка статуса `CREATED` -> проверка лимита `UPDATE_ORDER` -> атомарный возврат прежних остатков и резервирование новых -> пересчёт суммы и повторная проверка промокода (если сумма стала ниже `min_order_amount` или промокод невалиден — промокод снимается, `promo_code_id = NULL`, `current_uses -= 1`) -> запись `UPDATE_ORDER`.
- **`POST /orders/{id}/cancel`**: проверка владельца -> статус `CREATED` или `PAYMENT_PENDING` -> возврат стока -> `promo.current_uses -= 1` -> `status = CANCELED`.
- **`POST /orders/{id}/status`** (только `ADMIN`): пошаговый перевод статуса по графу состояний; при переводе в `CANCELED` также возвращает сток и использование промокода.

### 8. Структурированное JSON-логирование API (1 балл)
Middleware `internal/middleware/logging.go` логирует **каждый** запрос в JSON (`stdout`) с обязательными полями:
`request_id`, `method`, `endpoint` (нормализованный OpenAPI-шаблон, например `/products/{id}`), `status_code`, `duration_ms`, `user_id` (UUID или `null`), `timestamp` (ISO 8601 / RFC3339Nano).
- В каждый ответ добавляется заголовок `X-Request-Id`.
- Для `POST` / `PUT` / `DELETE` логируется `request_body`, при этом `password`, `refresh_token` и `access_token` рекурсивно заменяются на `"***"` (а невалидный JSON логируется как `"[invalid json]"` без утечки сырого тела).

### 9. JWT-авторизация (1 балл)
- Эндпоинты `POST /auth/register`, `POST /auth/login`, `POST /auth/refresh` (публичные, как и `GET /health`).
- **Access token**: HS256, `15m` (настраивается `JWT_ACCESS_TTL`), содержит `sub` (UUID), `role`, `type: "access"`.
- **Refresh token**: HS256, `7d` (`168h`, настраивается `JWT_REFRESH_TTL`); в таблице `refresh_tokens` хранится SHA-256 хеш. При вызове `/auth/refresh` старый токен помечается `revoked_at` (под `FOR UPDATE`) и выпускается новая пара — повторное использование старого refresh-токена отклоняется с `401 REFRESH_TOKEN_INVALID`.
- Middleware `internal/middleware/auth.go` различает просроченный (`401 TOKEN_EXPIRED`) и невалидный (`401 TOKEN_INVALID`) access-токен.

### 10. Ролевая модель RBAC (1 балл)

| Операция | `USER` | `SELLER` | `ADMIN` |
|---|---|---|---|
| `GET /health`, `POST /auth/*` | Public | Public | Public |
| `GET /products`, `GET /products/{id}` | Да | Да | Да |
| `POST /products` | `403 ACCESS_DENIED` | Да (`seller_id = sub`) | Да |
| `PUT /products/{id}`, `DELETE /products/{id}` | `403 ACCESS_DENIED` | Только свои (`403 ACCESS_DENIED` на чужие) | Любые |
| `POST /orders` | Да | `403 ACCESS_DENIED` | Да |
| `GET /orders/{id}`, `PUT /orders/{id}`, `POST /orders/{id}/cancel` | Только свои (`403 ORDER_OWNERSHIP_VIOLATION` на чужие) | `403 ACCESS_DENIED` | Любые |
| `POST /orders/{id}/status` | `403 ACCESS_DENIED` | `403 ACCESS_DENIED` | Да |
| `POST /promo-codes` | `403 ACCESS_DENIED` | Да | Да |

---

## Переменные окружения

| Переменная | По умолчанию | Описание |
|---|---|---|
| `PORT` | `8082` | Порт HTTP-сервера |
| `DATABASE_URL` | `postgres://marketplace:marketplace@localhost:5432/marketplace?sslmode=disable` | Строка подключения PostgreSQL |
| `JWT_SECRET` | `dev-marketplace-secret-key-change-in-production` | Секрет подписи HS256 |
| `JWT_ACCESS_TTL` | `15m` | Время жизни access-токена |
| `JWT_REFRESH_TTL` | `168h` (7 дней) | Время жизни refresh-токена |
| `ORDER_RATE_LIMIT_MINUTES` | `1` | Минимальный интервал между `CREATE_ORDER` / `UPDATE_ORDER` (в минутах) |

---

## Запуск и проверка

### 1. Запуск в Docker Compose (сборка + Flyway + PostgreSQL + App)
```bash
docker compose up --build -d
docker compose ps
curl -i http://localhost:8082/health
```

### 2. Полный E2E-сценарий (happy path + edge cases + RBAC + промокоды + state machine)
```bash
./scripts/e2e_demo.sh
```

### 3. Просмотр таблиц в PostgreSQL и JSON-логов
```bash
# История миграций Flyway
docker compose exec postgres psql -U marketplace -d marketplace -c "SELECT version, description, success FROM flyway_schema_history;"

# Проверка данных в таблицах
docker compose exec postgres psql -U marketplace -d marketplace -c "SELECT id, email, role FROM users;"
docker compose exec postgres psql -U marketplace -d marketplace -c "SELECT id, name, price, stock, status, seller_id FROM products;"
docker compose exec postgres psql -U marketplace -d marketplace -c "SELECT code, discount_type, discount_value, current_uses, max_uses FROM promo_codes;"
docker compose exec postgres psql -U marketplace -d marketplace -c "SELECT id, user_id, status, promo_code_id, total_amount, discount_amount FROM orders;"
docker compose exec postgres psql -U marketplace -d marketplace -c "SELECT order_id, product_id, quantity, price_at_order FROM order_items;"
docker compose exec postgres psql -U marketplace -d marketplace -c "SELECT user_id, operation_type, created_at FROM user_operations;"

# Просмотр структурированных JSON-логов (включая замаскированный password: "***")
docker compose logs --tail=20 app
```

### 4. Локальная кодогенерация, линтер и unit-тесты (без Docker)
```bash
make generate
go vet ./...
go test -v -race ./...
go build ./cmd/server
```

### 5. Остановка и очистка
```bash
docker compose down -v
```
