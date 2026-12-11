-- Smart Warehouse Cassandra Schema (3-node cluster, NetworkTopologyStrategy, RF=3)
-- Query-driven denormalized data model (NO JOINs).

CREATE KEYSPACE IF NOT EXISTS warehouse
WITH replication = {
    'class': 'NetworkTopologyStrategy',
    'dc1': 3
};

-- Query 1: Inventory of a product in a specific zone (and all zones of a product in one partition)
CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product_zone (
    product_id text,
    zone_id text,
    available_quantity int,
    reserved_quantity int,
    last_event_timestamp timestamp,
    last_supplier_id text,
    updated_at timestamp,
    PRIMARY KEY ((product_id), zone_id)
);

-- Query 2: Total product inventory across all warehouse zones
CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product (
    product_id text,
    total_available int,
    total_reserved int,
    last_event_timestamp timestamp,
    updated_at timestamp,
    PRIMARY KEY (product_id)
);

-- Query 3: All products stored in a specific warehouse zone
CREATE TABLE IF NOT EXISTS warehouse.inventory_by_zone (
    zone_id text,
    product_id text,
    available_quantity int,
    reserved_quantity int,
    last_supplier_id text,
    updated_at timestamp,
    PRIMARY KEY ((zone_id), product_id)
);

-- Query 4: Order state and reserved items by order_id
CREATE TABLE IF NOT EXISTS warehouse.orders_by_id (
    order_id text,
    status text,
    items_json text,
    last_event_timestamp timestamp,
    updated_at timestamp,
    PRIMARY KEY (order_id)
);

-- Query 5: Idempotency ledger (deduplication of at-least-once Kafka deliveries)
CREATE TABLE IF NOT EXISTS warehouse.processed_events (
    event_id text,
    event_type text,
    processed_at timestamp,
    PRIMARY KEY (event_id)
);

-- Query 6: Audit log of applied events per product ordered newest-first
CREATE TABLE IF NOT EXISTS warehouse.event_history (
    product_id text,
    event_timestamp timestamp,
    event_id text,
    event_type text,
    zone_id text,
    to_zone_id text,
    quantity int,
    order_id text,
    supplier_id text,
    schema_version int,
    PRIMARY KEY ((product_id), event_timestamp, event_id)
) WITH CLUSTERING ORDER BY (event_timestamp DESC, event_id ASC);

-- Utility table for non-destructive live Consistency Level demos (ONE vs QUORUM vs ALL)
CREATE TABLE IF NOT EXISTS warehouse.consistency_probe (
    probe_id text,
    value text,
    updated_at timestamp,
    PRIMARY KEY (probe_id)
);
