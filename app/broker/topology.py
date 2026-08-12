"""Топология RabbitMQ, общая для outbox-relay (публикация), API (который
объявляет топологию при старте) и consumer'а платежей.
"""

from faststream.rabbit import ExchangeType, RabbitExchange, RabbitQueue

from app.config import get_settings

settings = get_settings()

# Заголовок, хранящий число ретраев, которые уже прошло сообщение.
# Исходное сообщение: x-retry-count = 0 (попытка 1). После каждого ретрая
# заголовок инкрементируется, т.е. x-retry-count = N означает "это попытка N+1".
RETRY_HEADER = "x-retry-count"

MAX_RETRIES = settings.max_processing_retries

# Экспоненциальный backoff между попытками доставки RabbitMQ, в миллисекундах.
# retry.1 ждёт 2s, retry.2 - 4s, retry.3 - 8s.
BASE_DELAY_MS = 2_000
RETRY_DELAYS_MS = [
    BASE_DELAY_MS * (2 ** (attempt - 1))
    for attempt in range(1, MAX_RETRIES + 1)
]

# --- основной exchange / очередь ----------------------------------------------
main_exchange = RabbitExchange(
    name="payments.exchange", type=ExchangeType.DIRECT, durable=True
)
payments_new_queue = RabbitQueue(
    name="payments.new",
    durable=True,
    routing_key="payments.new",
)

# --- retry (delay) exchange / очереди задержки --------------------------------
retry_exchange = RabbitExchange(
    name="payments.retry.exchange", type=ExchangeType.DIRECT, durable=True
)


def retry_queue(attempt: int) -> RabbitQueue:
    """attempt нумеруется с 1 (1, 2, 3)."""
    ttl_ms = RETRY_DELAYS_MS[attempt - 1]
    return RabbitQueue(
        name=f"payments.retry.{attempt}",
        durable=True,
        routing_key=f"retry.{attempt}",
        arguments={
            "x-message-ttl": ttl_ms,
            "x-dead-letter-exchange": main_exchange.name,
            "x-dead-letter-routing-key": "payments.new",
        },
    )


retry_queues = [retry_queue(i) for i in range(1, MAX_RETRIES + 1)]

# --- exchange / очередь dead letter -------------------------------------------
dlx_exchange = RabbitExchange(
    name="payments.dlx", type=ExchangeType.DIRECT, durable=True
)
dlq_queue = RabbitQueue(
    name="payments.dlq",
    durable=True,
    routing_key="payments.new.dlq",
)