# Маркетплейс: OpenAPI и CRUD

Домашнее задание 2. Команды ниже запускаются из этой папки.

Один сервис на Python 3.12 и FastAPI. Контракт — `src/main/resources/openapi/marketplace.yaml`. Схема PostgreSQL накатывается Flyway до старта API. Бизнес-логика в `impl/` реализует сгенерированные базовые классы, отдельных ручных HTTP DTO нет.

## Запуск

Нужны Docker и Docker Compose v2.

```bash
docker compose up --build -d
docker compose logs -f api
```

В логах сначала Flyway применяет `V1__init`, затем uvicorn пишет `Application startup complete`. Проверка:

```bash
curl -i http://localhost:8080/health
```

Ожидаемый ответ:

```text
HTTP/1.1 200 OK

{"status":"ok"}
```

Остановка и чистая база:

```bash
docker compose down
```

Postgres с хоста слушает порт `5433`. Из контейнера:

```bash
docker compose exec postgres psql -U marketplace -d marketplace
```

Лимит частоты заказа — `ORDER_RATE_LIMIT_MINUTES=1`. Второй `POST /orders` или `PUT /orders/{id}` того же пользователя в эту минуту вернёт `429 ORDER_LIMIT_EXCEEDED`. Чтобы сразу повторить успешный сценарий:

```bash
docker compose exec postgres psql -U marketplace -d marketplace \
  -c "UPDATE user_operations SET created_at = now() - interval '2 minutes';"
```

## Демонстрация на защите

Регистрация продавца и покупателя, товар, заказ, затем таблицы.

```bash
curl -s -X POST localhost:8080/auth/register -H 'Content-Type: application/json' \
  -d '{"email":"seller@example.com","password":"password1","role":"SELLER"}'
curl -s -X POST localhost:8080/auth/register -H 'Content-Type: application/json' \
  -d '{"email":"user@example.com","password":"password1","role":"USER"}'

seller_token=$(curl -s -X POST localhost:8080/auth/login -H 'Content-Type: application/json' \
  -d '{"email":"seller@example.com","password":"password1"}' \
  | python3 -c 'import sys,json; print(json.load(sys.stdin)["access_token"])')
user_token=$(curl -s -X POST localhost:8080/auth/login -H 'Content-Type: application/json' \
  -d '{"email":"user@example.com","password":"password1"}' \
  | python3 -c 'import sys,json; print(json.load(sys.stdin)["access_token"])')

product=$(curl -s -D /tmp/product.headers -X POST localhost:8080/products \
  -H "Authorization: Bearer $seller_token" -H 'Content-Type: application/json' \
  -d '{"name":"Book","description":"A novel","price":100.00,"stock":5,"category":"books","status":"ACTIVE"}')
echo "$product"
grep -i x-request-id /tmp/product.headers
product_id=$(printf '%s' "$product" | python3 -c 'import sys,json; print(json.load(sys.stdin)["id"])')

curl -s -D /tmp/order.headers -X POST localhost:8080/orders \
  -H "Authorization: Bearer $user_token" -H 'Content-Type: application/json' \
  -d "{\"items\":[{\"product_id\":\"$product_id\",\"quantity\":2}]}"
grep -i x-request-id /tmp/order.headers
```

В ответе заказа заголовок `X-Request-Id`, статус `CREATED`, `total_amount` = 200, в позиции `price_at_order` = 100. В логе `docker compose logs api` та же строка JSON: `request_id`, `method`, `endpoint`, `status_code`, `duration_ms`, `user_id`, `timestamp`. У `POST /auth/register` в теле лога `password` равен `***`.

Таблицы после заказа. Остаток книги — 3, строка товара на месте:

```bash
docker compose exec postgres psql -U marketplace -d marketplace \
  -c 'SELECT id, name, stock, status FROM products;' \
  -c 'SELECT id, status, total_amount, discount_amount FROM orders;' \
  -c 'SELECT product_id, quantity, price_at_order FROM order_items;'
```

Полный автоматический прогон тех же правил: `python3 scripts/e2e.py`.

## 1. OpenAPI CRUD

Спецификация: `src/main/resources/openapi/marketplace.yaml`.

| Метод | Путь | Что делает |
| --- | --- | --- |
| `POST` | `/products` | Создаёт товар, `seller_id` берётся из токена |
| `GET` | `/products/{id}` | Карточка по id |
| `GET` | `/products` | Страница: `page` с нуля, `size` по умолчанию 20, фильтры `status` и `category` |
| `PUT` | `/products/{id}` | Полная замена полей |
| `DELETE` | `/products/{id}` | Статус `ARCHIVED`, строка остаётся |

Ответ списка — `items`, `totalElements`, `page`, `size`. Категория сравнивается точно.

## 2. Схемы

Три отдельные схемы товара: `ProductCreate`, `ProductUpdate`, `ProductResponse`. В ответе есть `id`, `seller_id`, `created_at`, `updated_at`. Их нет в теле создания.

| Поле | Ограничение в контракте |
| --- | --- |
| `name` | строка, 1–255 |
| `description` | строка до 4000, nullable |
| `price` | `number`, `format: decimal`, `minimum: 0.01` |
| `stock` | целое, `minimum: 0` |
| `category` | строка, 1–100 |
| `status` | `ACTIVE`, `INACTIVE`, `ARCHIVED` |
| даты | `string`, `format: date-time` |

У заказа отдельные `OrderCreate`, `OrderUpdate`, `OrderResponse`. У промокода — `PromoCodeCreate` и `PromoCodeResponse`.

## 3. Кодогенерация

Генератор `openapi-generator` 7.12.0, цель `python-fastapi`. Команда сборки образа сама запускает генерацию: первая стадия `Dockerfile` вызывает `docker-entrypoint.sh generate`. Повтор локально:

```bash
./scripts/generate.sh
```

Результат — `generated/`. Каталог в `.gitignore`. Маршруты и pydantic-модели живут в `openapi_server`. Классы в `impl/` наследуют `BaseAuthApi`, `BaseProductsApi`, `BaseOrdersApi`, `BasePromoCodesApi`. Генератор ищет эти подклассы и вызывает их. Свои модели запросов и ответов не объявляются.

## 4. PostgreSQL и базовый CRUD

Flyway 10 применяет `src/main/resources/db/migration/V1__init.sql` отдельным контейнером и завершается до старта API. Ручного SQL при запуске нет.

`created_at` — `DEFAULT now()`. `updated_at` на `products` и `orders` ставит триггер `set_updated_at` перед `UPDATE`. Индекс `idx_products_status` на `products(status)`.

Мягкое удаление — `impl/products.py`, метод `delete_product`: `UPDATE products SET status = 'ARCHIVED'`. После `DELETE` строка видна в `SELECT`.

Показать на защите:

```bash
docker compose exec postgres psql -U marketplace -d marketplace -c '\d products'
docker compose exec postgres psql -U marketplace -d marketplace \
  -c "SELECT version, description, success FROM flyway_schema_history;"
```

## 5. Ошибки

Все ответы об ошибке — JSON `error_code`, `message`, опционально `details`. Коды перечислены в схеме `ErrorResponse`. Обработчик — `app/errors.py`.

| Код | HTTP | Когда |
| --- | --- | --- |
| `VALIDATION_ERROR` | 400 | Тело или query не проходят контракт |
| `TOKEN_INVALID` | 401 | Нет токена, подпись неверна, неверный пароль |
| `TOKEN_EXPIRED` | 401 | Access token просрочен |
| `REFRESH_TOKEN_INVALID` | 401 | Refresh не принят или уже использован |
| `ACCESS_DENIED` | 403 | Роли недостаточно |
| `ORDER_OWNERSHIP_VIOLATION` | 403 | Заказ другого пользователя |
| `PRODUCT_NOT_FOUND` | 404 | Нет товара |
| `ORDER_NOT_FOUND` | 404 | Нет заказа |
| `PRODUCT_INACTIVE` | 409 | Товар не `ACTIVE` |
| `ORDER_HAS_ACTIVE` | 409 | Уже есть заказ в `CREATED` или `PAYMENT_PENDING` |
| `INSUFFICIENT_STOCK` | 409 | Остатка меньше запрошенного, список в `details.items` |
| `INVALID_STATE_TRANSITION` | 409 | Запрещённый переход или правка не из `CREATED` |
| `PROMO_CODE_INVALID` | 422 | Код не найден, выключен, истёк или исчерпан |
| `PROMO_CODE_MIN_AMOUNT` | 422 | Сумма ниже минимума промокода |
| `ORDER_LIMIT_EXCEEDED` | 429 | С прошлого `CREATE_ORDER` или `UPDATE_ORDER` прошло меньше N минут |

## 6. Валидация

Ограничения стоят в OpenAPI и попадают в pydantic-модели. Невалидный запрос останавливается в FastAPI и не доходит до `impl/`. Ответ — `VALIDATION_ERROR`, в `details.violations` поле и текст.

Проверки, которые удобно показать:

```bash
curl -s -X POST localhost:8080/products \
  -H "Authorization: Bearer $seller_token" -H 'Content-Type: application/json' \
  -d '{"name":"","price":100,"stock":1,"category":"books","status":"ACTIVE"}'

curl -s -X POST localhost:8080/products \
  -H "Authorization: Bearer $seller_token" -H 'Content-Type: application/json' \
  -d '{"name":"Book","price":0,"stock":1,"category":"books","status":"ACTIVE"}'
```

Пустое имя и цена 0 дают 400. Цена 0.01 проходит. У позиции заказа `quantity` от 1 до 999, позиций от 1 до 50. Промокод — `^[A-Z0-9_]{4,20}$`.

## 7. Заказы

Код — `impl/orders.py`. Создание, замена позиций и отмена идут в одной транзакции: при ошибке остаток и счётчик промокода откатываются. Перед изменением остатка строки товаров блокируются `SELECT ... FOR UPDATE` в порядке id.

Порядок проверок при `POST /orders`:

1. С последнего `CREATE_ORDER` прошло не меньше N минут.
2. Нет заказа в `CREATED` или `PAYMENT_PENDING`.
3. Каждый товар есть и в статусе `ACTIVE`.
4. `stock >= quantity`. В `details.items` — `product_id`, `requested`, `available`.
5. `stock` уменьшается на `quantity`.
6. В позицию пишется `price_at_order = product.price`. Позже цена карточки на этот заказ не влияет.
7. Сумма — сумма `price_at_order * quantity`. Промокод проверяется после суммы: активен, `current_uses < max_uses`, сейчас внутри `[valid_from, valid_until]`, сумма не ниже `min_order_amount`. Процентная скидка не больше 70% суммы. Фиксированная — не больше суммы. `current_uses` увеличивается на 1.
8. В `user_operations` пишется `CREATE_ORDER`, статус заказа — `CREATED`.

`PUT /orders/{id}` разрешён только в `CREATED` и только владельцу. Сначала старый остаток возвращается, затем новые позиции проходят те же проверки и резервируются заново. Если промокод уже был и новая сумма ниже минимума, скидка снимается, `promo_code_id` обнуляется, `current_uses` уменьшается.

`POST /orders/{id}/cancel` разрешён из `CREATED` и `PAYMENT_PENDING`. Остаток возвращается, использование промокода уменьшается, статус становится `CANCELED`.

Цепочка дальше: `POST /orders/{id}/transition` с телом `{"status":"PAYMENT_PENDING"}`, затем `PAID`, `SHIPPED`, `COMPLETED`. Прыжок через статус и отмена из `PAID` — `INVALID_STATE_TRANSITION`.

Показать нехватку остатка и чужой заказ:

```bash
curl -s -X POST localhost:8080/orders \
  -H "Authorization: Bearer $user_token" -H 'Content-Type: application/json' \
  -d "{\"items\":[{\"product_id\":\"$product_id\",\"quantity\":99}]}"
```

## 8. Логи

`app/logging.py`, middleware на каждый запрос. Поля: `request_id`, `method`, `endpoint`, `status_code`, `duration_ms`, `user_id`, `timestamp` в ISO 8601. Без токена `user_id` равен `null`. Для `POST`, `PUT`, `DELETE` в лог попадает тело, ключи `password`, `refresh_token`, `access_token` заменяются на `***`. Тот же `request_id` уходит в ответе как `X-Request-Id`.

## 9. Авторизация

`POST /auth/register`, `POST /auth/login`, `POST /auth/refresh` открыты. Остальные маршруты требуют `Authorization: Bearer`.

Access token живёт 20 минут (`JWT_ACCESS_TTL_SECONDS=1200`). Refresh — 14 дней. В access claim `role` и `typ=access`. Refresh записывается в `refresh_tokens` и при обмене удаляется: повтор того же refresh даёт `REFRESH_TOKEN_INVALID`. Проверка подписи — `overrides/security_api.py`. Пароль хранится как bcrypt-хеш.

Роль при регистрации можно передать явно: `USER`, `SELLER`, `ADMIN`. Без поля назначается `USER`.

## 10. Роли

| Операция | USER | SELLER | ADMIN |
| --- | --- | --- | --- |
| Чтение товаров | любые | любые | любые |
| Запись товаров | запрещено | только свои | любые |
| Заказы | только свои | запрещено | любые |
| `POST /promo-codes` | запрещено | да | да |

Чужой товар продавца и запрет роли — `ACCESS_DENIED`. Чужой заказ покупателя — `ORDER_OWNERSHIP_VIOLATION`. Схема `bearerAuth` описана в OpenAPI, на `/auth/*` security пустой.

Показать запрет:

```bash
curl -s -X POST localhost:8080/products \
  -H "Authorization: Bearer $user_token" -H 'Content-Type: application/json' \
  -d '{"name":"Nope","price":10,"stock":1,"category":"books","status":"ACTIVE"}'
```

Ответ — `403 ACCESS_DENIED`.

## Где смотреть код

| Вопрос на защите | Файл |
| --- | --- |
| Контракт и коды ошибок | `src/main/resources/openapi/marketplace.yaml` |
| Таблицы, индекс, триггер | `src/main/resources/db/migration/V1__init.sql` |
| Генерация при сборке | `Dockerfile`, первая стадия |
| Каталог и архивация | `impl/products.py` |
| Заказ, остаток, промокод, статусы | `impl/orders.py` |
| Промокод | `impl/promo.py` |
| Регистрация и токены | `impl/auth.py` |
| Проверка access token | `overrides/security_api.py` |
| Формат ошибки | `app/errors.py` |
| JSON-лог | `app/logging.py` |

Коротко, если спросят «почему так»:

- Контракт первичен: ограничения и модели генерируются из YAML, сервис им подчиняется.
- Остаток и заказ меняются в одной транзакции, иначе сбой между резервом и записью заказа оставит склад несогласованным.
- Цена в позиции — снимок. Правка карточки после заказа не переписывает уже посчитанную сумму.
- Скидка сверху ограничена 70%, потому что для превышения нет отдельного кода ошибки: запрос остаётся успешным, скидка срезается.
- Refresh одноразовый: строка в `refresh_tokens` удаляется при обмене, украденный старый токен больше не проходит.

## Состав папки

```text
README.md
docker-compose.yml
Dockerfile
requirements.txt
src/main/resources/openapi/marketplace.yaml
src/main/resources/db/migration/V1__init.sql
app/
impl/
overrides/security_api.py
scripts/generate.sh
scripts/e2e.py
```
