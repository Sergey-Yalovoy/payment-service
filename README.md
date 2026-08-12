# Payment Processing Service

Тестовое задание. Асинхронный микросервис обработки платежей: API создаёт платёж, событие публикуется в RabbitMQ (Outbox
pattern), отдельный consumer проводит платёж через эмулятор платёжного шлюза, обновляет статус в БД и шлёт
webhook-уведомление клиенту. Есть идемпотентность, retry с экспоненциальной задержкой и Dead Letter Queue.

Стек: FastAPI, Pydantic v2, SQLAlchemy 2.0 (async), asyncpg, Alembic, FastStream (RabbitMQ), httpx, PostgreSQL 16,
RabbitMQ 3.13, Docker Compose, pytest.

## Как это работает

Клиент отправляет POST-запрос в FastAPI.

API в рамках одной транзакции создаёт запись о платеже в таблице payments и одновременно создаёт запись в outbox.
Благодаря этому мы гарантируем, что платёж и событие о нём либо сохранятся вместе, либо транзакция полностью откатится.

Затем фоновая задача outbox relay периодически читает необработанные записи из outbox. Для параллельной обработки
используется FOR UPDATE SKIP LOCKED, чтобы несколько экземпляров relay не взяли одну и ту же запись.

Relay публикует событие в RabbitMQ через payments.exchange, после чего сообщение попадает в очередь payments.new.

consumer на FastStream получает сообщение и сначала валидирует его с помощью Pydantic-схемы.

После успешной валидации PaymentService выполняет основную бизнес-логику: обращается к платёжному шлюзу и обновляет
статус платежа в базе данных.

После этого consumer отправляет webhook внешней системе.

Если обработка завершилась успешно, сообщение подтверждается через ACK и удаляется из основной очереди.

Если во время обработки произошла ошибка, сообщение отправляется на повторную обработку через delay-очередь.
Используются три очереди с задержками: retry.1 - 2 секунды, retry.2 - 4 секунды и retry.3 - 8 секунд.

После трёх неудачных попыток сообщение больше не отправляется на retry, а помещается в payments.dlq - очередь для
сообщений, которые не удалось обработать автоматически.

## Тонкие и важные моменты

### Outbox pattern

При создании платежа в **одной транзакции** сохраняются строка `payments` и строка
`outbox` (`event_type=payment.new`). Публикация события не теряется даже если брокер недоступен в момент запроса:
фоновая задача (`app/outbox_relay.py`) в lifespan FastAPI-приложения каждые `OUTBOX_POLL_INTERVAL_SECONDS` (по умолчанию
0.5с)
выбирает неопубликованные строки `SELECT ... FOR UPDATE SKIP LOCKED`, публикует их в RabbitMQ и помечает `published`.
`SKIP LOCKED` делает safe одновременный запуск нескольких инстансов реле.

### Классификация ошибок (Permanent vs Transient)

Это центральное решение: retry лечит только временные сбои, поэтому сообщения с принципиально невалидным контентом не
должны гоняться по очереди.

- **Permanent** (ретраить бессмысленно) → сразу `payments.dlq`:
    - `payment_id` отсутствует / не является UUID;
    - `event_type` <> `payment.new`;
    - тело не проходит `PaymentCreatedMessage.model_validate`. Валидация тела - единственное место, где проверяется
      контракт сообщения.
- **Transient** (может пройти с повторной попытки) → delay-очереди `retry.1/2/3`, после исчерпания бюджета →
  `payments.dlq`:
    - `PaymentNotFoundError` - существо возможно ещё не видно из БД (гонка outbox→consumer);
    - `PaymentGatewayError` - шлюз упал (timeout, 5xx). **Отличие**: бизнес-отказ шлюза (шлюз вернул "declined") - это
      нормальный результат → статус `FAILED`, webhook отправляется, сообщение ACK. Исключение шлюза → обработка не
      завершена → retry.
    - `WebhookDeliveryError` - endpoint временно недоступен.

Иерархия ошибок: `app/consumer/errors.py`. Политика retry/DLQ: `app/broker/retry.py`.

### Идемпотентность consumer'а (at-least-once)

При повторной доставке сообщения (`x-retry-count > 0`) платёж может быть уже в терминальном статусе.
`PaymentService.process` проверяет статус: если `PENDING` - вызывает шлюз; иначе - **пропускает шлюз** (повторного
списания нет) и просто переотправляет webhook с уже известным результатом. Это типичная схема для at-least-once
delivery.

```
attempt 1: gateway → success, DB → succeeded, webhook → 500 (retry)
attempt 2: DB → succeeded, gateway → SKIP, webhook → retry
attempt 3: DB → succeeded, gateway → SKIP, webhook → retry
DLQ
```

Платеж при этом уже `succeeded`, а webhook не доставлен. Для ТЗ это норм (DLQ даёт возможность разобраться вручную); в
проде стоило бы вынести доставку webhook в отдельную сущность/outbox.

## Запуск (Docker)

```bash
cp .env.example .env        # при желании поменять ключи/пароли
docker compose up --build
```

Поднимаются: `postgres`, `rabbitmq` (management UI: http://localhost:15672, guest/guest), одноразовый `migrate` (alembic
upgrade head), `api`
(http://localhost:8000), `consumer`.

Проверка:

```bash
curl http://localhost:8000/health
curl http://localhost:8000/docs    # OpenAPI
```

## Локальный запуск без Docker (для разработки)

```bash
pip install poetry
poetry install
# поднимите postgres и rabbitmq сами, укажите адреса в .env
alembic upgrade head
uvicorn app.main:app --reload            # терминал 1: API
faststream run app.consumer.handler:app  # терминал 2: consumer
```

## Тесты

```bash
poetry run pytest tests
```

Тесты запускаются на SQLite базе данных в памяти (модели используют диалектно-независимые sa.Uuid / JSON ().with_variant
(JSONB, "postgresql"), поэтому те же метаданные работают на SQLite в тестах и на Postgres в production). Взаимодействие
с брокером тестируется с помощью фейкового брокера — RabbitMQ не требуется. Покрыто:

- `tests/test_broker_retry.py` - backoff формула (2s/4s/8s), attempt number, роутинг retry → DLQ;
- `tests/test_consumer_schemas.py` - контракт сообщения: валидное/невалидное тело;
- `tests/test_payment_service.py` - всё про шлюз: успех/отказ/исключение, `PaymentNotFound`, идемпотентность (шлюз не
  вызывается повторно);
- `tests/test_webhook.py` - успех и ошибки доставки → `WebhookDeliveryError`;
- `tests/test_handler.py` - оркестрация: невалидное сообщение → сразу DLQ, transient → retry, исчерпание попыток → DLQ,
  отказ webhook → retry.

### E2E против живого стека

`tests/test_e2e.py` гоняет полный путь через реальные RabbitMQ/Postgres/API:
платёж создаётся по HTTP, consumer проводит его через шлюз, webhook реально приходит на приёмник; отдельный тест
проверяет, что недоступный webhook прогоняет сообщение через `retry.1/2/3` и оно ложится в `payments.dlq`.

По умолчанию e2e-тесты пропускаются; запуск только при поднятом стеке:

```bash
docker compose up --build
poetry run pytest tests/test_e2e.py --run-e2e -v
```

Конфигурация через env: `E2E_API_URL`, `E2E_API_KEY`, `E2E_RABBITMQ_URL + _USER/_PASSWORD`,
`E2E_WEBHOOK_RECEIVER_URL` (с хоста, по умолчанию `http://localhost:8800`),
`E2E_CONSUMER_WEBHOOK_URL` (адрес, который consumer кладёт в `webhook_url`, по умолчанию
`http://test-webhook:8800/webhook`).

## Примеры запросов

Ключ по умолчанию из `.env.example` - `super-secret-api-key`.

### Создать платёж

```bash
curl -X POST http://localhost:8000/api/v1/payments \
  -H "X-API-Key: super-secret-api-key" \
  -H "Idempotency-Key: order-42-attempt-1" \
  -H "Content-Type: application/json" \
  -d '{
        "amount": 1500.00,
        "currency": "RUB",
        "description": "Оплата заказа #42",
        "metadata": {"order_id": 42, "customer_id": "cust_1"},
        "webhook_url": "http://test-webhook:8800/webhook"
      }'
```

`webhook_url` для docker compose указывай сетевым адресом сервиса
`http://test-webhook:8800/webhook`: consumer работает в отдельном контейнере, и
`localhost:8800` внутри него укажет на сам consumer, а не на приёмник webhook. Для локального запуска consumer'а на
хосте используй `http://localhost:8800/webhook`. Ответ `202 Accepted` с `payment_id`. Повторный запрос с тем же
`Idempotency-Key` вернёт `200 OK` с существующим платёжом.

### Получить платёж

```bash
curl http://localhost:8000/api/v1/payments/<payment_id> \
  -H "X-API-Key: super-secret-api-key"
```

### Webhook-уведомление

Consumer шлёт POST на `webhook_url`:

```json
{
  "payment_id": "b3f2b1a0-...",
  "status": "succeeded",
  "amount": "1500.00",
  "currency": "RUB",
  "processed_at": "2026-08-10T18:50:21.812345Z"
}
```

## Миграции

```bash
docker compose run --rm migrate alembic upgrade head          # применить
docker compose run --rm migrate alembic revision --autogenerate -m "описание"
```

## Что можно улучшить дальше (за рамками тестового)

- Вынести доставку webhook в отдельную сущность `WebhookDelivery` (таблица
    + независимый retry) - сейчас при исчерпании retry-бюджета вебхук может остаться недоставленным при уже `succeeded`
      платеже.
- Метрики/трейсинг (Prometheus/OpenTelemetry) для очередей и обработчика.
- Rate limiting и ротация API-ключей вместо одного статического значения.
- Отдельный процесс для outbox relay (сейчас он живёт в lifespan API).