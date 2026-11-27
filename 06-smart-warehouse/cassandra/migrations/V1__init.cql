-- Keyspace с NetworkTopologyStrategy и фактором репликации 3 (по одной реплике в каждой стойке dc1)
CREATE KEYSPACE IF NOT EXISTS warehouse
WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 3}
AND durable_writes = true;

USE warehouse;

-- UDT для позиций заказа (денормализованно хранится прямо в записи заказа)
CREATE TYPE IF NOT EXISTS order_item (
    product_id text,
    zone_id text,
    quantity int
);

-- 1. Остатки товара по зонам
-- Поддерживает запросы:
--   SELECT * FROM inventory_by_product_zone WHERE product_id = ? AND zone_id = ?;
--   SELECT * FROM inventory_by_product_zone WHERE product_id = ?;
CREATE TABLE IF NOT EXISTS inventory_by_product_zone (
    product_id text,
    zone_id text,
    available_quantity int,
    reserved_quantity int,
    supplier_id text,
    last_event_ts timestamp,
    updated_at timestamp,
    PRIMARY KEY ((product_id), zone_id)
) WITH CLUSTERING ORDER BY (zone_id ASC);

-- 2. Агрегированные остатки товара по всему складу (по всем зонам суммарно)
-- Поддерживает запрос:
--   SELECT * FROM inventory_by_product WHERE product_id = ?;
CREATE TABLE IF NOT EXISTS inventory_by_product (
    product_id text,
    total_available int,
    total_reserved int,
    supplier_id text,
    last_event_ts timestamp,
    updated_at timestamp,
    PRIMARY KEY ((product_id))
);

-- 3. Все товары в конкретной зоне склада
-- Поддерживает запрос:
--   SELECT * FROM inventory_by_zone WHERE zone_id = ?;
CREATE TABLE IF NOT EXISTS inventory_by_zone (
    zone_id text,
    product_id text,
    available_quantity int,
    reserved_quantity int,
    supplier_id text,
    last_event_ts timestamp,
    updated_at timestamp,
    PRIMARY KEY ((zone_id), product_id)
) WITH CLUSTERING ORDER BY (product_id ASC);

-- 4. Заказы на отгрузку (для ORDER_CREATED / ORDER_COMPLETED)
CREATE TABLE IF NOT EXISTS orders_by_id (
    order_id text,
    status text,
    items list<frozen<order_item>>,
    last_event_ts timestamp,
    created_at timestamp,
    updated_at timestamp,
    PRIMARY KEY ((order_id))
);

-- 5. Справочник зон склада и их вместимости
CREATE TABLE IF NOT EXISTS warehouse_zones (
    zone_id text,
    description text,
    capacity int,
    PRIMARY KEY ((zone_id))
);

-- 6. История складских событий по товару (для аудита и проверки Schema Evolution V1/V2)
-- Clustering key event_ts DESC возвращает последние операции первыми без сортировки в памяти
CREATE TABLE IF NOT EXISTS events_by_product (
    product_id text,
    event_ts timestamp,
    event_id text,
    event_type text,
    zone_id text,
    target_zone_id text,
    quantity int,
    supplier_id text,
    schema_version int,
    outcome text,
    kafka_partition int,
    kafka_offset bigint,
    processed_at timestamp,
    PRIMARY KEY ((product_id), event_ts, event_id)
) WITH CLUSTERING ORDER BY (event_ts DESC, event_id ASC);

-- 7. Таблица идемпотентности (дедупликация повторно доставленных событий по event_id, TTL 7 дней)
CREATE TABLE IF NOT EXISTS processed_events (
    event_id text,
    event_type text,
    outcome text,
    supplier_id text,
    schema_version int,
    kafka_partition int,
    kafka_offset bigint,
    processed_at timestamp,
    PRIMARY KEY ((event_id))
) WITH default_time_to_live = 604800;

-- Начальные зоны склада
INSERT INTO warehouse_zones (zone_id, description, capacity) VALUES ('ZONE-A', 'Основной стеллаж приёмки A', 10000);
INSERT INTO warehouse_zones (zone_id, description, capacity) VALUES ('ZONE-B', 'Зона комплектации B', 10000);
INSERT INTO warehouse_zones (zone_id, description, capacity) VALUES ('ZONE-C', 'Зона резервного хранения C', 20000);
