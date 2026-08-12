"""Shared RabbitMQ topology used by both the outbox relay (publisher) and the
payment consumer.

Topology
--------
payments.exchange (direct)
    -> payments.new         (routing key "payments.new")   -- main work queue

payments.retry.exchange (direct)
    -> payments.retry.1     (routing key "retry.1", TTL 2s)  -- delay queues,
    -> payments.retry.2     (routing key "retry.2", TTL 4s)     each dead-letters
    -> payments.retry.3     (routing key "retry.3", TTL 8s)     back into
                                                                 payments.exchange /
                                                                 payments.new once the
                                                                 TTL expires.

payments.dlx (direct)
    -> payments.dlq         (routing key "payments.new.dlq") -- final resting place
                                                                 for messages that
                                                                 failed 3 processing
                                                                 attempts.
"""

from faststream.rabbit import ExchangeType, RabbitExchange, RabbitQueue

from app.config import get_settings

settings = get_settings()
RETRY_HEADER = "x-retry-count"
MAX_RETRIES = settings.max_processing_retries
BASE_DELAY = 2_000
RETRY_DELAYS_MS = [BASE_DELAY ** x for x in range(1, MAX_RETRIES + 1)]  # exponential backoff: 2s, 4s, 8s

# --- main exchange / queue -------------------------------------------------
main_exchange = RabbitExchange(name="payments.exchange", type=ExchangeType.DIRECT, durable=True)
payments_new_queue = RabbitQueue(
    name="payments.new",
    durable=True,
    routing_key="payments.new",
)

# --- retry (delay) exchange / queues ---------------------------------------
retry_exchange = RabbitExchange(
    name="payments.retry.exchange", type=ExchangeType.DIRECT, durable=True
)


def retry_queue(attempt: int) -> RabbitQueue:
    """attempt is 1-based (1, 2, 3)."""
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

# --- dead letter exchange / queue -------------------------------------------
dlx_exchange = RabbitExchange(name="payments.dlx", type=ExchangeType.DIRECT, durable=True)
dlq_queue = RabbitQueue(
    name="payments.dlq",
    durable=True,
    routing_key="payments.new.dlq",
)
