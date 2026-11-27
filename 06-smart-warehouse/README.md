# Smart Warehouse: Event-Driven State Management with Cassandra

Домашнее задание 6. Все команды ниже запускаются из папки `06-smart-warehouse`.

Событийная система управления складом на Python 3.12 (FastAPI + `confluent-kafka` + `fastavro` + `cassandra-driver`), Apache Kafka (KRaft), Schema Registry (Karapace, Confluent-совместимый API), кластере Apache Cassandra из 3 нод и связке Prometheus + Grafana.

```text
WMS Service (REST :8090) ──(Avro + Schema ID)──► Kafka [warehouse-events, 3 partitions]
           │                                                  │
           ▼                                                  ▼
  Schema Registry (:8085)                       Consumer Service (:8080, group: warehouse-state-consumer)
  [BACKWARD: V1 + V2]                              │                          │
                                    (QUORUM, LOGGED BATCH)             (poison / invalid)
                                                   ▼                          ▼
                                    Cassandra Cluster (3 nodes)      Kafka [warehouse-events-dlq]
                                    cassandra-1, cassandra-2, cassandra-3
                                    (NetworkTopologyStrategy, RF=3)
```

## Запуск

Нужны Docker и Docker Compose v2. При первом запуске поочерёдный бутстрап трёх нод Cassandra (`rack1` → `rack2` → `rack3`), автоматическое применение CQL-миграций и регистрация Avro-схем занимают около 1.5–2 минут.

```bash
docker compose up --build -d
```

Проверка готовности:

```bash
curl -i http://localhost:8090/health
curl -i http://localhost:8080/health
docker exec cassandra-1 nodetool status
```

Полный автоматический прогон всех 8 E2E-сценариев из задания (пункты 1–10):

```bash
python3 scripts/e2e.py
```

Остановка:

```bash
docker compose down
```

Порты на хосте:
- `8090` — WMS Producer Service (`POST /events`, `GET /dlq`, `GET /schemas`, `GET /health`, `GET /metrics`)
- `8080` — Consumer Service (`GET /health`, `GET /metrics`, `GET /state/...`)
- `8085` — Schema Registry (Confluent REST API)
- `9092` — Kafka broker
- `9042` — Cassandra (`cassandra-1`)
- `9090` — Prometheus (метрики и правила алертов)
- `3000` — Grafana (`admin` / `admin`, анонимный доступ включён, дашборд открывается сразу на главной)

---

## Архитектурные решения и обоснования (для защиты)

### 1. Семантика Kafka Consumer (п. 1)

- Группа потребителей: `warehouse-state-consumer`.
- `enable.auto.commit = False`, `auto.offset.reset = "earliest"`.
- Реализована строгая **at-least-once** семантика: синхронный `consumer.commit(message=msg, asynchronous=False)` вызывается **только после**:
  1. успешного выполнения `LOGGED BATCH` в Cassandra с `ConsistencyLevel.QUORUM`, либо
  2. пропуска уже известного дубликата (`processed_events`) / устаревшего по `timestamp` события, либо
  3. подтверждённой записи невалидного («ядовитого») события в `warehouse-events-dlq`.
- **Разделение ошибок данных и сбоев хранилища:** если недоступен кворум Cassandra (например, остановлены сразу 2 из 3 нод), это временный инфраструктурный сбой, а не ошибка события. В этом случае `consumer-service` увеличивает `cassandra_write_errors_total`, **не коммитит offset**, переводит `/health` в `503` и повторяет попытку с backoff до восстановления кворума — ни одно событие не теряется и не улетает ложно в DLQ.

### 2. Модель данных Cassandra: Query-First проектирование (п. 2)

В Cassandra нет `JOIN` и распределённых транзакций в реляционном смысле, поэтому таблицы спроектированы строго под паттерны чтения с осознанной денормализацией (`cassandra/migrations/V1__init.cql`):

| Таблица | Primary Key | Паттерн запроса и обоснование выбора ключей |
| --- | --- | --- |
| `inventory_by_product_zone` | `((product_id), zone_id)` `CLUSTERING ORDER BY (zone_id ASC)` | Partition key `product_id` кладёт все зоны одного SKU в одну партицию: точечный запрос `WHERE product_id = ? AND zone_id = ?` и выборка всех зон товара `WHERE product_id = ?` выполняются за 1 обращение к одной партиции без `ALLOW FILTERING`. |
| `inventory_by_product` | `((product_id))` | Готовый агрегат (`total_available`, `total_reserved`) по всему складу для мгновенного чтения `WHERE product_id = ?` за $O(1)$ без суммирования зон на стороне приложения. |
| `inventory_by_zone` | `((zone_id), product_id)` `CLUSTERING ORDER BY (product_id ASC)` | Инвертированная проекция для запроса «все товары в зоне» (`WHERE zone_id = ?`). Товары внутри зоны отсортированы по `product_id`. |
| `orders_by_id` | `((order_id))` | Состояние заказа (`CREATED` → `COMPLETED`) со списком позиций `list<frozen<order_item>>` (UDT). Позволяет при `ORDER_COMPLETED` точно знать, в каких зонах списывать зарезервированный товар. |
| `events_by_product` | `((product_id), event_ts, event_id)` `CLUSTERING ORDER BY (event_ts DESC, event_id ASC)` | Аудит-лог операций по товару. Обратный порядок кластеризации `event_ts DESC` отдаёт свежие события первыми без сортировки в памяти; `event_id` гарантирует уникальность при совпадающем времени. |
| `processed_events` | `((event_id))` `default_time_to_live = 604800` | Таблица идемпотентности ($O(1)$ проверка дубля по `event_id`). TTL 7 дней предотвращает бесконечный рост таблицы. |
| `warehouse_zones` | `((zone_id))` | Справочник зон склада и их вместимости. |

Почему для остатков выбраны обычные `int`, а не `counter`-колонки Cassandra:
1. Операции над `counter` в Cassandra **не идемпотентны** при ретраях драйвера/координатора.
2. Событие `INVENTORY_COUNTED` требует абсолютного присваивания (`available_quantity = counted_quantity`), что невозможно с `counter`.
3. `counter`-таблицы нельзя объединять с обычными таблицами (`orders_by_id`, `processed_events`, `events_by_product`) в единый `LOGGED BATCH`.

### 3. Консистентность денормализованных таблиц — `LOGGED BATCH` (п. 5)

Каждое событие формирует один `BatchStatement(batch_type=BatchType.LOGGED, consistency_level=ConsistencyLevel.QUORUM)`, в который входят одновременно:
- обновление `inventory_by_product_zone`,
- обновление `inventory_by_zone`,
- обновление `inventory_by_product`,
- обновление `orders_by_id` (для заказов),
- запись аудита `events_by_product` и ключа идемпотентности `processed_events`.

В Cassandra `LOGGED BATCH` не ускоряет запись, а решает именно задачу **атомарности между денормализованными таблицами**: координатор сначала сохраняет `batchlog` на репликах в других стойках и гарантированно доводит все мутации батча до конца, исключая рассинхронизацию между `inventory_by_zone` и `inventory_by_product` или запись остатка без фиксации `event_id` в `processed_events`.

### 4. События вне порядка (п. 6) и Dead Letter Queue (п. 7)

- **Защита от out-of-order событий:** у каждой сущности хранится `last_event_ts` (UTC с точностью до миллисекунд). Если приходит событие с `event.timestamp < last_event_ts`, оно не затирает более свежее состояние, фиксируется в аудите и `processed_events` со статусом `OUT_OF_ORDER_SKIPPED`, после чего коммитится offset.
- **DLQ (`warehouse-events-dlq`):** ошибки десериализации Avro, отрицательное/нулевое количество (`quantity <= 0`), попытка отгрузить или зарезервировать больше доступного остатка (`INSUFFICIENT_STOCK`), некорректный переход статуса заказа перехватываются и отправляются в `warehouse-events-dlq` с полным исходным событием, кодом ошибки, текстом причины, временем и `(partition, offset)`. Цикл консьюмера не падает и продолжает обрабатывать следующие сообщения.

### 5. Кластер из 3 нод и выбор Consistency Level (п. 8)

Кластер развёрнут в `dc1` на трёх стойках (`rack1`, `rack2`, `rack3`) со стратегией `NetworkTopologyStrategy` и `replication_factor = 3`: каждая партиция хранится на всех 3 нодах.

- **Запись (`WRITE_CONSISTENCY = QUORUM`):** подтверждение от $\lfloor 3/2 \rfloor + 1 = 2$ нод. Кластер переживает потерю любой одной ноды без потери данных.
- **Чтение в консьюмере (`READ_CONSISTENCY = QUORUM`, настраивается через env):** выбран **`QUORUM`**, а не `ONE`.
  - **Обоснование trade-off:** consumer является *stateful* — перед применением дельты (`available -= quantity`) и проверкой `processed_events` / `last_event_ts` он читает текущее состояние из Cassandra. При формуле $R + W > RF$ ($2 + 2 = 4 > 3$) читающий кворум гарантированно пересекается с последним пишущим кворумом минимум на одной ноде (**строгая консистентность**).
  - Если бы использовался `CL = ONE`, после возвращения отставшей ноды (до завершения hinted handoff / read repair) чтение могло бы попасть на неё, прочитать устаревший остаток и неверно посчитать баланс, либо пропустить запись в `processed_events`.
  - При этом `QUORUM` на чтение и запись сохраняет полную отказоустойчивость при падении 1 ноды из 3 (остаются 2 живые реплики), уступая `ONE` лишь ~1–2 мс сетевой задержки внутри ДЦ.
  - В отличие от `QUORUM`, уровень `ALL` требует ответа всех 3 реплик и теряет доступность при падении хотя бы одной ноды (`503 Unavailable`).

### 6. Эволюция схем Avro через Schema Registry (п. 10)

Используется стратегия совместимости **`BACKWARD`** (новая схема-читатель V2 может без ошибок читать сообщения, записанные старой схемой-писателем V1).

- **V1 (`schemas/ProductReceived_v1.avsc`):** базовые поля `event_id`, `event_type`, `timestamp`, `product_id`, `zone_id`, `quantity`.
- **V2 (`schemas/ProductReceived_v2.avsc`):** добавлено опциональное поле `{"name": "supplier_id", "type": ["null", "string"], "default": null}`.
- Формат сообщений в Kafka — стандартный бинарный Confluent wire format (`0x00` + 4-байтовый `schema_id` + Avro payload).
- При чтении `consumer-service` извлекает `schema_id` пакета, загружает схему писателя из Schema Registry и выполняет **Avro Schema Resolution** в последнюю схему читателя (V2): для V1-сообщений `supplier_id` автоматически резолвится в `null` (`schema_version = 1`), для V2 — извлекается переданный `supplier_id` (`schema_version = 2`).

**Пошаговая инструкция по добавлению новой версии схемы (например, V3):**
1. Создать файл `schemas/ProductReceived_v3.avsc`, добавив новое поле с типом-объединением `["null", "<type>"]` и обязательным `"default": null` (правило `BACKWARD`-совместимости).
2. Проверить совместимость через Schema Registry API перед регистрацией:
   ```bash
   curl -s -X POST http://localhost:8085/compatibility/subjects/ProductReceived/versions/latest \
     -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
     -d "{\"schemaType\":\"AVRO\",\"schema\":$(jq -Rs . < schemas/ProductReceived_v3.avsc)}"
   ```
   Ожидаемый ответ: `{"is_compatible": true}`.
3. Зарегистрировать схему в subject `ProductReceived`:
   ```bash
   curl -s -X POST http://localhost:8085/subjects/ProductReceived/versions \
     -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
     -d "{\"schemaType\":\"AVRO\",\"schema\":$(jq -Rs . < schemas/ProductReceived_v3.avsc)}"
   ```
4. При необходимости сохранения нового поля добавить колонку в Cassandra (`ALTER TABLE warehouse.inventory_by_product_zone ADD ...`) и обновить consumer (сначала деплоится consumer, так как стратегия `BACKWARD`, затем продюсеры переходят на V3).

---

## Демонстрация на защите (по сценариям 1–8)

### Сценарий 1. Базовый цикл склада (п. 1–3)

```bash
# Приёмка 100 шт. SKU-001 в ZONE-A
curl -s -X POST http://localhost:8090/events -H 'Content-Type: application/json' \
  -d '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-001","zone_id":"ZONE-A","quantity":100}' | jq

# Проверка через CQL и через REST
docker exec cassandra-1 cqlsh -e "SELECT product_id, zone_id, available_quantity, reserved_quantity FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-001' AND zone_id='ZONE-A';"
docker exec cassandra-1 cqlsh -e "SELECT product_id, total_available, total_reserved FROM warehouse.inventory_by_product WHERE product_id='SKU-001';"

# Резервирование 30 шт., перемещение 20 шт. в ZONE-B, отгрузка 10 шт.
curl -s -X POST http://localhost:8090/events -H 'Content-Type: application/json' \
  -d '{"event_type":"PRODUCT_RESERVED","product_id":"SKU-001","zone_id":"ZONE-A","quantity":30}' | jq
curl -s -X POST http://localhost:8090/events -H 'Content-Type: application/json' \
  -d '{"event_type":"PRODUCT_MOVED","product_id":"SKU-001","from_zone_id":"ZONE-A","to_zone_id":"ZONE-B","quantity":20}' | jq
curl -s -X POST http://localhost:8090/events -H 'Content-Type: application/json' \
  -d '{"event_type":"PRODUCT_SHIPPED","product_id":"SKU-001","zone_id":"ZONE-A","quantity":10}' | jq

# Создание и завершение заказа на 15 шт.
curl -s -X POST http://localhost:8090/events -H 'Content-Type: application/json' \
  -d '{"event_type":"ORDER_CREATED","order_id":"ORD-DEMO-1","items":[{"product_id":"SKU-001","quantity":15,"zone_id":"ZONE-A"}]}' | jq
curl -s http://localhost:8080/state/product/SKU-001 | jq

curl -s -X POST http://localhost:8090/events -H 'Content-Type: application/json' \
  -d '{"event_type":"ORDER_COMPLETED","order_id":"ORD-DEMO-1"}' | jq
curl -s http://localhost:8080/state/product/SKU-001 | jq
```

### Сценарий 2. Идемпотентность (п. 4)

```bash
# Отправляем одно и то же событие дважды с одинаковым event_id
curl -s -X POST http://localhost:8090/events -H 'Content-Type: application/json' \
  -d '{"event_id":"idem-demo-001","event_type":"PRODUCT_RECEIVED","product_id":"SKU-002","zone_id":"ZONE-A","quantity":50}' | jq
curl -s -X POST http://localhost:8090/events -H 'Content-Type: application/json' \
  -d '{"event_id":"idem-demo-001","event_type":"PRODUCT_RECEIVED","product_id":"SKU-002","zone_id":"ZONE-A","quantity":50}' | jq

# Остаток остаётся 50 (не 100)
curl -s http://localhost:8080/state/product/SKU-002/zone/ZONE-A | jq
```

### Сценарий 3. Консистентность денормализованных таблиц (п. 5)

```bash
curl -s -X POST http://localhost:8090/events -H 'Content-Type: application/json' \
  -d '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-003","zone_id":"ZONE-A","quantity":100}' | jq

docker exec cassandra-1 cqlsh -e "
SELECT product_id, zone_id, available_quantity FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-003' AND zone_id='ZONE-A';
SELECT product_id, total_available FROM warehouse.inventory_by_product WHERE product_id='SKU-003';
SELECT zone_id, product_id, available_quantity FROM warehouse.inventory_by_zone WHERE zone_id='ZONE-A';
"
```

### Сценарий 4. События вне порядка (п. 6)

```bash
curl -s -X POST http://localhost:8090/events -H 'Content-Type: application/json' \
  -d '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-004","zone_id":"ZONE-A","quantity":100,"timestamp":"2026-04-01T12:00:00Z"}' | jq
curl -s -X POST http://localhost:8090/events -H 'Content-Type: application/json' \
  -d '{"event_type":"PRODUCT_SHIPPED","product_id":"SKU-004","zone_id":"ZONE-A","quantity":20,"timestamp":"2026-04-01T12:05:00Z"}' | jq
# Опоздавшее событие 12:02 (< 12:05) игнорируется, остаток остаётся 80
curl -s -X POST http://localhost:8090/events -H 'Content-Type: application/json' \
  -d '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-004","zone_id":"ZONE-A","quantity":50,"timestamp":"2026-04-01T12:02:00Z"}' | jq

curl -s http://localhost:8080/state/product/SKU-004/zone/ZONE-A | jq
```

### Сценарий 5. Dead Letter Queue (п. 7)

```bash
# Невалидное событие (quantity = -5) уходит в warehouse-events-dlq
curl -s -X POST http://localhost:8090/events -H 'Content-Type: application/json' \
  -d '{"event_type":"PRODUCT_SHIPPED","product_id":"SKU-004","zone_id":"ZONE-A","quantity":-5}' | jq

# Просмотр содержимого DLQ через API или напрямую из Kafka
curl -s 'http://localhost:8090/dlq?limit=5' | jq
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:29092 \
  --topic warehouse-events-dlq --from-beginning --max-messages 1 --timeout-ms 5000
```

### Сценарий 6. Кластер Cassandra (3 ноды) и сравнение `ONE` vs `QUORUM` vs `ALL` (п. 8)

```bash
docker exec cassandra-1 nodetool status

curl -s -X POST http://localhost:8090/events -H 'Content-Type: application/json' \
  -d '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-006","zone_id":"ZONE-A","quantity":200}' | jq

# Останавливаем вторую ноду
docker stop cassandra-2

# Отправляем событие — кворум из 2 оставшихся нод продолжает запись и чтение
curl -s -X POST http://localhost:8090/events -H 'Content-Type: application/json' \
  -d '{"event_type":"PRODUCT_SHIPPED","product_id":"SKU-006","zone_id":"ZONE-A","quantity":50}' | jq

# Сравнение уровней консистентности при упавшей ноде:
curl -i 'http://localhost:8080/state/product/SKU-006/zone/ZONE-A?cl=ONE'     # 200 OK
curl -i 'http://localhost:8080/state/product/SKU-006/zone/ZONE-A?cl=QUORUM'  # 200 OK
curl -i 'http://localhost:8080/state/product/SKU-006/zone/ZONE-A?cl=ALL'     # 503 Unavailable (required_replicas=3, alive_replicas=2)

# Возвращаем ноду в кластер
docker start cassandra-2
docker exec cassandra-1 nodetool status
```

### Сценарий 7. Мониторинг, Consumer Lag и алерты (п. 9)

- Health: `curl -i http://localhost:8080/health`
- Метрики Prometheus: `curl -s http://localhost:8080/metrics | grep -E 'consumer_lag|events_processed_total|event_processing_duration_seconds|cassandra_write_errors_total'`
- Дашборд Grafana: `http://localhost:3000` (дашборд **Smart Warehouse — Consumer Monitoring**)
- Проверка роста `consumer_lag` и срабатывания алерта `HighConsumerLag`:
  ```bash
  docker stop consumer-service
  for i in $(seq 1 10); do
    curl -s -X POST http://localhost:8090/events -H 'Content-Type: application/json' \
      -d "{\"event_type\":\"PRODUCT_RECEIVED\",\"product_id\":\"SKU-LAG-$i\",\"zone_id\":\"ZONE-A\",\"quantity\":5}" >/dev/null
  done
  sleep 6
  curl -s http://localhost:9090/api/v1/alerts | jq
  docker start consumer-service
  ```

### Сценарий 8. Schema Evolution V1 и V2 (п. 10)

```bash
# Обе версии схемы в Schema Registry
curl -s http://localhost:8085/subjects/ProductReceived/versions | jq
curl -s http://localhost:8085/subjects/ProductReceived/versions/1 | jq
curl -s http://localhost:8085/subjects/ProductReceived/versions/2 | jq

# Событие V1 (без supplier_id) и событие V2 (с supplier_id="SUP-001")
curl -s -X POST http://localhost:8090/events -H 'Content-Type: application/json' \
  -d '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-V1","zone_id":"ZONE-A","quantity":40,"schema_version":1}' | jq
curl -s -X POST http://localhost:8090/events -H 'Content-Type: application/json' \
  -d '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-V2","zone_id":"ZONE-A","quantity":60,"supplier_id":"SUP-001","schema_version":2}' | jq

# В Cassandra у V1 supplier_id = null, у V2 supplier_id = "SUP-001"
docker exec cassandra-1 cqlsh -e "SELECT product_id, zone_id, available_quantity, supplier_id FROM warehouse.inventory_by_product_zone WHERE product_id IN ('SKU-V1', 'SKU-V2');"
```
