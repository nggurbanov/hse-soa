# HSE — Service-Oriented Architecture (SOA)

Домашние задания по курсу «Сервис-ориентированные архитектуры» (ВШЭ).

## Содержание

| Домашнее задание | Тема | Стек | Папка |
|---|---|---|---|
| **ДЗ 1** | Архитектура маркетплейса (C4 Container) + базовый `/health`-сервис | Go, PlantUML, Docker | [hw1/](./hw1) |
| **ДЗ 2** | Маркетплейс: OpenAPI-first CRUD, заказы, промокоды, JWT + RBAC | Go, `oapi-codegen`, `kin-openapi`, PostgreSQL, Flyway | [hw2/](./hw2) |
| **ДЗ 3** | Бронирование авиабилетов: REST + gRPC, 3NF, Redis Sentinel, Retry + Circuit Breaker | Go, gRPC, Protobuf, PostgreSQL ×2, Redis Sentinel | [hw3/](./hw3) |
| **ДЗ 5** | Аналитика онлайн-кинотеатра: события, Kafka Avro, ClickHouse, Parquet S3, Retention | Python 3.11, Kafka (2 брокера), Schema Registry, ClickHouse, PostgreSQL, MinIO, Grafana | [hw5/](./hw5) |
| **ДЗ 6** | Умный склад: Event-Driven WMS, Avro V1→V2, Cassandra (3 узла, RF=3, QUORUM), DLQ, мониторинг | Python 3.11, Kafka, Schema Registry, Cassandra ×3, Prometheus, Grafana | [hw6/](./hw6) |

## Запуск

Каждое задание автономно и запускается из своей папки через `docker compose up -d --build`. Подробные инструкции, архитектурные решения и сценарии проверки описаны в `README.md` внутри каждой директории.
