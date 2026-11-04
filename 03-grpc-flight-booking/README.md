# Flight Booking: gRPC + Redis

Домашнее задание 3. Команды ниже запускаются из этой папки.

Два сервиса на Python 3.12. Booking Service принимает REST и ходит во Flight Service по gRPC. У каждого сервиса своя PostgreSQL. Миграции накатывает Flyway. Flight Service кеширует рейсы в Redis Sentinel. Сгенерированный код из `.proto` в git не входит: его собирает Docker.

```text
Client (REST) → Booking Service → (gRPC) → Flight Service
                     ↓                          ↓
                PostgreSQL               PostgreSQL + Redis Sentinel
```

## Запуск

Нужны Docker и Docker Compose v2.

```bash
docker compose up --build -d
```

Проверка:

```bash
curl -i http://localhost:8081/health
curl -i http://localhost:8082/health
```

Ожидаемый ответ обоих:

```text
HTTP/1.1 200 OK

{"status":"ok"}
```

Остановка и чистые базы:

```bash
docker compose down
```

Порты с хоста: Booking REST `8081`, Flight health `8082`, Flight gRPC `50051`, Postgres рейсов `5434`, Postgres броней `5435`, Redis master `6381`, replica `6382`, Sentinel `26379`.

Полный сценарий:

```bash
python3 scripts/e2e.py
```

Перед прогоном скрипт сбрасывает места на сидовых рейсах и брони тестового пользователя, затем перезапускает Booking Service (сброс circuit breaker). Полная пересборка с чистыми томами: `python3 scripts/e2e.py --fresh`.

## Демонстрация на защите

Сиды уже в базе. Рейс `SU1234` на 2026-04-01: `11111111-1111-1111-1111-111111111111`, цена 4500, 180 мест.

```bash
curl -s 'http://localhost:8081/flights?origin=SVO&destination=LED&date=2026-04-01'
curl -s http://localhost:8081/flights/11111111-1111-1111-1111-111111111111

booking=$(curl -s -D /tmp/booking.headers -X POST http://localhost:8081/bookings \
  -H 'Content-Type: application/json' \
  -d '{"user_id":"99999999-9999-9999-9999-999999999999","flight_id":"11111111-1111-1111-1111-111111111111","passenger_name":"Ivan Petrov","passenger_email":"ivan@example.com","seat_count":2}')
echo "$booking"
booking_id=$(printf '%s' "$booking" | python3 -c 'import sys,json; print(json.load(sys.stdin)["id"])')

curl -s http://localhost:8081/bookings/$booking_id
curl -s 'http://localhost:8081/bookings?user_id=99999999-9999-9999-9999-999999999999'
curl -s -X POST http://localhost:8081/bookings/$booking_id/cancel
```

В ответе создания статус `CONFIRMED`, `unit_price` = 4500, `total_price` = 9000. После отмены статус `CANCELLED`, места на рейсе снова 180.

Нехватка мест — рейс `S72001` на 2 места:

```bash
curl -s -X POST http://localhost:8081/bookings -H 'Content-Type: application/json' \
  -d '{"user_id":"99999999-9999-9999-9999-999999999999","flight_id":"66666666-6666-6666-6666-666666666666","passenger_name":"Anna","passenger_email":"anna@example.com","seat_count":2}'
curl -s -X POST http://localhost:8081/bookings -H 'Content-Type: application/json' \
  -d '{"user_id":"99999999-9999-9999-9999-999999999999","flight_id":"66666666-6666-6666-6666-666666666666","passenger_name":"Oleg","passenger_email":"oleg@example.com","seat_count":1}'
```

Второй запрос вернёт `409 NOT_ENOUGH_SEATS`.

Вызов Flight Service без ключа:

```bash
docker compose exec flight-service python -c "import grpc; from flight.v1 import flight_pb2, flight_pb2_grpc; s=flight_pb2_grpc.FlightServiceStub(grpc.insecure_channel('127.0.0.1:50051'));
try:
    s.GetFlight(flight_pb2.GetFlightRequest(id='11111111-1111-1111-1111-111111111111'), timeout=3)
except grpc.RpcError as e:
    print(e.code().name, e.details())"
```

Ожидается `UNAUTHENTICATED`.

Кеш: дважды `GET /flights/{id}`, затем `docker compose logs flight-service | grep cache_`. Есть `cache_miss` и `cache_hit`.

Circuit breaker: `docker compose stop flight-service`, несколько `GET /flights/{id}` подряд. После порога сразу `503 FLIGHT_SERVICE_UNAVAILABLE`, в логах Booking Service переходы `CLOSED → OPEN`. Затем `docker compose start flight-service` и пауза `CB_OPEN_SECONDS` — пробный запрос закрывает контур.

SQL:

```bash
docker compose exec postgres-flight psql -U flights -d flights \
  -c "SELECT flight_number, origin, destination, available_seats, status FROM flights ORDER BY departure_time;"
docker compose exec postgres-flight psql -U flights -d flights \
  -c "SELECT booking_id, seat_count, status FROM seat_reservations;"
docker compose exec postgres-booking psql -U bookings -d bookings \
  -c "SELECT id, flight_id, seat_count, unit_price, total_price, status FROM bookings;"
```

## 1. gRPC-контракт Flight Service

Файл `proto/flight/v1/flight.proto`. Методы — операции предметной области, не обёртки над таблицами: `SearchFlights`, `GetFlight`, `ReserveSeats`, `ReleaseReservation`. Рядом `UpdateFlight` — мутация для инвалидации кеша.

Даты — `google.protobuf.Timestamp`. Статусы рейса и резервации — `enum`. Коды ошибок перечислены в комментарии к сервису: `NOT_FOUND`, `RESOURCE_EXHAUSTED`, `FAILED_PRECONDITION`, `INVALID_ARGUMENT`, `UNAUTHENTICATED`.

Кодогенерация `protoc` через `grpcio-tools`. Локально: `scripts/generate.sh`. В образе то же самое делает первая стадия Dockerfile. Каталог `generated/` в `.gitignore`.

## 2. ER-диаграмма в 3NF

Диаграмма: `docs/er.puml`, картинка `docs/er-flight-booking.svg`.

Flight Service: `airlines`, `airports`, `flights`, `seat_reservations`. Имя авиакомпании и город аэропорта не хранятся в рейсе — нет транзитивных зависимостей. Пара `flight_number + departure_date` уникальна. `departure_date` — generated-колонка из `departure_time`, отдельного факта нет. Одному `booking_id` соответствует одна резервация (`UNIQUE`).

Booking Service: `passengers`, `bookings`. Имя пассажира зависит от email, поэтому вынесено. `user_id` — внешний идентификатор клиента, своей таблицы пользователей нет. `flight_id` ссылается на другой сервис, FK между базами нет. `unit_price` — снимок цены, `total_price = unit_price * seat_count`.

Ограничения: `available_seats >= 0`, `available_seats <= total_seats`, `total_seats > 0`, `price > 0`, `origin <> destination`, `arrival_time > departure_time`, `seat_count > 0`.

## 3. PostgreSQL и оба сервиса

Две базы: `postgres-flight` и `postgres-booking`. Flyway 10.22 применяет `V1__init.sql` и сиды `V2__seed.sql` до старта сервисов.

Booking Service — FastAPI, порт 8081: поиск и карточка рейса, создание / чтение / список / отмена брони.

Flight Service — gRPC на 50051 и HTTP `/health` на 8082. Реализация методов из пункта 1 в `flight-service/app/service.py`.

## 4. Межсервисное взаимодействие

`POST /bookings` всегда:

1. `GetFlight` — цена и статус.
2. `ReserveSeats` — атомарная проверка мест.
3. `total_price = seat_count * flight.price`.
4. Запись `CONFIRMED` в свою БД.

Если резерв не удался, строки брони нет. Если запись в БД упала после резерва, Booking Service вызывает `ReleaseReservation`.

`POST /bookings/{id}/cancel` проверяет `CONFIRMED`, вызывает `ReleaseReservation`, ставит `CANCELLED`.

## 5. Транзакционная целостность

`ReserveSeats`: `SELECT ... FOR UPDATE` по рейсу, проверка `available_seats`, уменьшение мест и `INSERT` резервации в одной транзакции. Повтор с тем же `booking_id` и тем же числом мест возвращает уже созданную `ACTIVE` резервацию.

`ReleaseReservation`: блокировка рейса, затем резервации. Возврат мест и статус `RELEASED` в одной транзакции. Повторный `RELEASED` идемпотентен.

В Booking Service бронь появляется только после успешного `ReserveSeats`.

## 6. Аутентификация gRPC

API Key в metadata `x-api-key`. Значение — `FLIGHT_API_KEY` в обоих контейнерах. Flight Service проверяет ключ interceptor-ом на всех RPC. Нет ключа или неверный — `UNAUTHENTICATED`.

## 7. Redis, cache-aside

Ключи: `flight:{id}`, `search:{origin}:{destination}:{date}`. TTL `CACHE_TTL_SECONDS=600`. Сначала кеш, при miss — БД, затем `SETEX`. Пустого бесконечного кеша нет. После `ReserveSeats`, `ReleaseReservation` и `UpdateFlight` удаляются карточка рейса и оба поисковых ключа маршрута. В логах `cache_hit`, `cache_miss`, `cache_write`, `cache_invalidate`.

## 8. Retry

Клиентский middleware Booking Service: максимум 3 попытки, паузы 100 / 200 / 400 мс. Повтор только для `UNAVAILABLE` и `DEADLINE_EXCEEDED`. Для `INVALID_ARGUMENT`, `NOT_FOUND`, `RESOURCE_EXHAUSTED` повтора нет. Мутация `ReserveSeats` идемпотентна по `booking_id`.

## 9. Redis Sentinel

В compose: master, replica и sentinel. Приложение использует `redis.sentinel.Sentinel` и читает `REDIS_SENTINEL_HOSTS` + `REDIS_MASTER_NAME=mymaster`. В sentinel включены `resolve-hostnames` и `announce-hostnames`, иначе Docker DNS не резолвится.

## 10. Circuit breaker

Тот же клиентский middleware, снаружи REST-обработчиков, оборачивает retry. Состояния `CLOSED`, `OPEN`, `HALF_OPEN`. Порог, таймаут OPEN и окно считаются из `CB_FAILURE_THRESHOLD`, `CB_OPEN_SECONDS`, `CB_WINDOW_SECONDS`. В OPEN запрос не идёт во Flight Service, клиент сразу получает `503 FLIGHT_SERVICE_UNAVAILABLE`. В логах видны переходы `from_state` / `to_state`.

## Карта кода

| Путь | Роль |
| --- | --- |
| `proto/flight/v1/flight.proto` | Контракт Flight Service |
| `docs/er.puml` | ER в 3NF |
| `flight-service/app/service.py` | gRPC-методы, транзакции, кеш |
| `flight-service/app/auth.py` | Проверка API Key |
| `flight-service/app/cache.py` | Sentinel-клиент и TTL |
| `booking-service/app/routes.py` | REST и флоу брони |
| `booking-service/app/flight_client.py` | gRPC-клиент и маппинг ошибок |
| `booking-service/app/grpc_channel.py` | Канал gRPC и сброс после UNAVAILABLE |
| `booking-service/app/interceptors.py` | API Key, retry, circuit breaker |
| `booking-service/app/circuit_breaker.py` | Конечный автомат |
| `scripts/e2e.py` | Сценарий защиты |

## Дерево

```text
03-grpc-flight-booking/
  proto/flight/v1/flight.proto
  docs/er.puml
  docker-compose.yml
  redis/sentinel.conf
  flight-service/
  booking-service/
  scripts/e2e.py
  scripts/generate.sh
```
