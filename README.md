# Payment Processing Service

Асинхронный микросервис обработки платежей: FastAPI + SQLAlchemy 2.0 (async) +
PostgreSQL + RabbitMQ (FastStream) + Alembic. Реализует Outbox pattern,
идемпотентность, retry с экспоненциальной задержкой и Dead Letter Queue.

## Архитектура

```
                 ┌──────────────┐        outbox table         ┌────────────────┐
 client ───POST──▶   API (FastAPI) ──────(same TX as payment)──▶   PostgreSQL   │
                 └──────┬───────┘                              └───────┬────────┘
                        │ background task                              │
                        │ (outbox relay, polls                         │ SELECT ... FOR UPDATE
                        │  pending rows every 0.5s)                    │ SKIP LOCKED
                        ▼                                               │
                 payments.exchange ──▶ payments.new (queue) ◀───────────┘
                                              │
                                              ▼
                                        Consumer (FastStream)
                                        1. вызывает эмулятор шлюза (2-5с, 90%/10%)
                                        2. обновляет статус платежа в БД
                                        3. шлёт webhook (httpx + tenacity retry)
                                              │
                                   при ошибке (1)/(2) ─┐
                                              ▼         │ retry.1 (2s TTL)
                                   payments.retry.exchange ─▶ retry.2 (4s TTL) ──┐
                                              ▲                retry.3 (8s TTL) ◀┘
                                              │ (после TTL истекает,             │
                                              │  DLX возвращает в payments.new)  │
                                              └───────────────────────────────────┘
                                   после 3 неудачных попыток ─▶ payments.dlx ─▶ payments.dlq
```

### Outbox pattern

При создании платежа в **одной транзакции** сохраняется строка `payments` и
строка `outbox` (`event_type=payment.new`). Так публикация события никогда не
теряется, даже если брокер недоступен в момент запроса.

Отдельная фоновая задача (`app/outbox_relay.py`), запущенная в `lifespan`
FastAPI-приложения, каждые `OUTBOX_POLL_INTERVAL_SECONDS` выбирает пачку
неопубликованных строк (`SELECT ... FOR UPDATE SKIP LOCKED` — безопасно для
нескольких инстансов API), публикует их в RabbitMQ и помечает `published`.

### RabbitMQ: exchange'и, очереди, retry, DLQ

| Объект | Тип | Назначение |
|---|---|---|
| `payments.exchange` | direct | основной exchange, публикация `payment.new` |
| `payments.new` | queue | очередь, которую слушает consumer |
| `payments.retry.exchange` | direct | exchange для delay-очередей |
| `payments.retry.1/2/3` | queue | TTL 2s / 4s / 8s, без консьюмеров; `x-dead-letter-exchange=payments.exchange` — по истечении TTL сообщение возвращается в `payments.new` |
| `payments.dlx` | direct | dead-letter exchange |
| `payments.dlq` | queue | финальная очередь для сообщений, не обработанных за 3 попытки |

Consumer при ошибке обработки (не webhook, а именно бизнес-логики/БД) читает
заголовок `x-retry-count` сообщения и:
- если `< 3` — публикует сообщение в `payments.retry.exchange` с соответствующим
  routing key (`retry.1/2/3`), увеличив счётчик в заголовке. Через TTL сообщение
  автоматически возвращается в `payments.new` (классический паттерн
  "delay queue" в RabbitMQ, без плагина delayed-message);
- если `>= 3` — публикует сообщение в `payments.dlx` → `payments.dlq`.

Ошибки доставки webhook обрабатываются **отдельно**, внутри самого consumer'а,
через `tenacity` (3 попытки, экспоненциальный backoff) — они не влияют на
статус платежа (он уже сохранён в БД) и не приводят к повторной обработке
через очередь.

### Идемпотентность

- **На уровне API**: заголовок `Idempotency-Key` обязателен. Если платёж с
  таким ключом уже существует — возвращается существующий платёж (200 OK)
  вместо создания дубликата. Гонки при параллельных запросах с одинаковым
  ключом дополнительно защищены уникальным индексом в БД
  (`payments.idempotency_key`) и обработкой `IntegrityError`.
- **На уровне consumer'а**: если сообщение из очереди доставлено повторно
  (redelivery), а платёж уже находится в терминальном статусе
  (`succeeded`/`failed`), эмулятор шлюза повторно не вызывается — просто ещё
  раз отправляется webhook с уже известным результатом.

### Аутентификация

Все эндпоинты `/api/v1/*` защищены статическим ключом в заголовке
`X-API-Key` (см. `app/auth.py`, значение — переменная окружения `API_KEY`).

## Стек

FastAPI, Pydantic v2, SQLAlchemy 2.0 (async, asyncpg), Alembic, FastStream
(RabbitMQ), httpx, tenacity, PostgreSQL 16, RabbitMQ 3.13, Docker Compose.

## Структура проекта

```
app/
  api/payments.py       # POST/GET /api/v1/payments
  consumer/
    main.py             # FastStream consumer: обработка + retry/DLQ routing
    gateway.py           # эмулятор внешнего платёжного шлюза
    webhook.py           # отправка webhook с retry (tenacity)
  broker.py              # топология RabbitMQ (exchanges/queues/DLQ)
  outbox_relay.py        # фоновая задача-реле outbox -> RabbitMQ
  models.py               # SQLAlchemy модели: Payment, Outbox
  schemas.py               # Pydantic v2 схемы запросов/ответов
  auth.py                   # проверка X-API-Key
  config.py                  # настройки (pydantic-settings)
  database.py                 # async engine/session
  main.py                      # FastAPI app + lifespan (broker connect, outbox relay)
alembic/                        # миграции
docker-compose.yml
Dockerfile
requirements.txt
```

## Запуск

1. Скопируйте пример переменных окружения:

   ```bash
   cp .env.example .env
   ```

2. Поднимите всё окружение:

   ```bash
   docker compose up --build
   ```

   Это поднимет: `postgres`, `rabbitmq` (management UI на
   http://localhost:15672, guest/guest), одноразовый сервис `migrate`
   (применяет Alembic-миграции и завершается), `api` (http://localhost:8000)
   и `consumer`.

3. Проверьте, что всё живо:

   ```bash
   curl http://localhost:8000/health
   ```

   Документация OpenAPI: http://localhost:8000/docs

### Локальный запуск без Docker (для разработки)

```bash
pip install -r requirements.txt
# поднимите postgres и rabbitmq локально, укажите их адреса в .env
alembic upgrade head
uvicorn app.main:app --reload            # терминал 1: API
faststream run app.consumer.main:app     # терминал 2: consumer
```

## Примеры запросов

Все примеры используют API-ключ по умолчанию из `.env.example`
(`super-secret-api-key`) — замените на свой в проде.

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
        "webhook_url": "https://example.com/webhooks/payments"
      }'
```

Ответ `202 Accepted`:

```json
{
  "payment_id": "b3f2b1a0-....",
  "status": "pending",
  "created_at": "2026-08-10T18:50:19.297239Z"
}
```

Повторный запрос с тем же `Idempotency-Key` вернёт `200 OK` с уже
существующим платежом (без повторной обработки).

### Получить платёж

```bash
curl http://localhost:8000/api/v1/payments/b3f2b1a0-.... \
  -H "X-API-Key: super-secret-api-key"
```

```json
{
  "payment_id": "b3f2b1a0-....",
  "amount": "1500.00",
  "currency": "RUB",
  "description": "Оплата заказа #42",
  "metadata": {"order_id": 42, "customer_id": "cust_1"},
  "status": "succeeded",
  "idempotency_key": "order-42-attempt-1",
  "webhook_url": "https://example.com/webhooks/payments",
  "created_at": "2026-08-10T18:50:19.297239Z",
  "processed_at": "2026-08-10T18:50:21.812345Z"
}
```

### Формат webhook-уведомления

Consumer отправляет `POST` на `webhook_url` с телом:

```json
{
  "payment_id": "b3f2b1a0-....",
  "status": "succeeded",
  "amount": "1500.00",
  "currency": "RUB",
  "processed_at": "2026-08-10T18:50:21.812345Z"
}
```

## Миграции

```bash
# создать новую миграцию по изменениям в моделях
docker compose run --rm migrate alembic revision --autogenerate -m "описание"

# применить миграции вручную
docker compose run --rm migrate alembic upgrade head
```

## Что можно улучшить дальше (за рамками тестового задания)

- Несколько инстансов outbox relay безопасны за счёт `SKIP LOCKED`, но для
  продакшена лучше вынести реле в отдельный процесс/сервис.
- Хранить статус доставки webhook (например, отдельную таблицу
  `webhook_deliveries`) для наблюдаемости неуспешных доставок.
- Метрики/трейсинг (Prometheus/OpenTelemetry) для очередей и обработчика.
- Rate limiting и ротация API-ключей вместо одного статического значения.
