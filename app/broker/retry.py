"""Политика retry/DLQ: решает, куда отправить сообщение после ошибки.

Политикой управляют две категории отказов (см. app/consumer/errors.py):

* Permanent-ошибки (невалидное сообщение, несоответствие схеме и т.п.) не
  исправятся ретраями -> сразу в dead-letter очередь.
* Transient-ошибки (БД недоступна, timeout шлюза, webhook недоступен и т.п.)
  могут пройти при повторной попытке -> направляются в delay-очереди RabbitMQ.
  Сообщение доставляется до ``MAX_RETRIES`` раз; если очередная доставка
  падает на последней попытке - сообщение dead-letter'ится.
"""

from faststream.rabbit import RabbitBroker, RabbitMessage

from app.broker.topology import (
    MAX_RETRIES,
    RETRY_HEADER,
    dlx_exchange,
    retry_exchange,
)

ROUTING_DLQ = "payments.new.dlq"


def get_attempt_number(message: RabbitMessage) -> int:
    """Номер текущей попытки доставки, начиная с 1.

    У исходного сообщения x-retry-count = 0 -> попытка 1; после n-го ретрая
    заголовок равен n -> попытка n+1.
    """
    retry_count = int((message.headers or {}).get(RETRY_HEADER, 0))
    return retry_count + 1


async def send_to_retry(broker: RabbitBroker, body: dict, attempt_number: int) -> None:
    """Публикует сообщение в delay-очередь для ``attempt_number``. По истечении
    TTL сообщение dead-letter'ится обратно в ``payments.new``.
    """
    await broker.publish(
        body,
        exchange=retry_exchange,
        routing_key=f"retry.{attempt_number}",
        headers={RETRY_HEADER: attempt_number},
    )


async def send_to_dlq(broker: RabbitBroker, body: dict, attempt_number: int) -> None:
    """Публикует сообщение в dead-letter очередь для ручного разбора."""
    await broker.publish(
        body,
        exchange=dlx_exchange,
        routing_key=ROUTING_DLQ,
        headers={RETRY_HEADER: attempt_number},
    )


async def route_transient_to_retry_or_dlq(
    broker: RabbitBroker, body: dict, attempt_number: int
) -> None:
    """Политика для transient-отказов: ретраить до последней разрешённой
    попытки, затем dead-letter.
    """
    if attempt_number <= MAX_RETRIES:
        await send_to_retry(broker, body, attempt_number)
    else:
        await send_to_dlq(broker, body, attempt_number)