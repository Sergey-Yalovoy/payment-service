"""Топология RabbitMQ, общая для outbox-relay (публикация), API (который
объявляет топологию при старте) и consumer'а платежей.
"""

from faststream.rabbit import ExchangeType, RabbitBroker, RabbitExchange, RabbitQueue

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


async def _declare_and_bind(
    broker: RabbitBroker,
    exchange: RabbitExchange,
    queue: RabbitQueue,
) -> None:
    """Объявляет exchange и очередь и биндит очередь к exchange.

    ``RabbitBroker.declare_queue`` сам по себе очередь к exchange'у НЕ
    привязывает (только к default exchange по имени очереди). Без явного
    bind'а сообщения, опубликованные в ``payments.retry.exchange`` /
    ``payments.dlx`` с routing_key нашей очереди, будут тихо отброшены, а
    retry/DLQ перестанут работать ("зависший" ретрай на первой попытке).
    """
    declared_exchange = await broker.declare_exchange(exchange)
    declared_queue = await broker.declare_queue(queue)
    await declared_queue.bind(
        declared_exchange,
        routing_key=queue.routing_key or queue.name,
    )


async def declare_topology(broker: RabbitBroker) -> None:
    """Идемпотентно объявляет всю топологию и привязывает все очереди.

    Используется на старте и API (публикатор), и consumer'а, чтобы сервис
    работал независимо от того, какой процесс поднимется первым.
    """
    await _declare_and_bind(broker, main_exchange, payments_new_queue)

    await broker.declare_exchange(retry_exchange)
    for queue in retry_queues:
        await _declare_and_bind(broker, retry_exchange, queue)

    await _declare_and_bind(broker, dlx_exchange, dlq_queue)
