"""RabbitMQ consumer: обработка сообщений, оркестрация и роутинг ошибок.

Единственная ответственность модуля: получить сообщение, провалидировать его,
передать бизнес-логике, отправить webhook и решить, куда уходят ошибки.

Роутинг ошибок:

    невалидное сообщение / нарушен контракт -> сразу в DLQ (без ретраев)
    платёж не найден -> transient retry -> DLQ (после 3)
    timeout/5xx шлюза -> transient retry -> DLQ (после 3)
    webhook недоступен -> transient retry -> DLQ (после 3)
"""

import logging

from faststream import FastStream
from faststream.rabbit import RabbitBroker, RabbitMessage
from pydantic import ValidationError

from app.broker.retry import (
    get_attempt_number,
    route_transient_to_retry_or_dlq,
    send_to_dlq,
)
from app.broker.topology import (
    dlq_queue,
    dlx_exchange,
    main_exchange,
    payments_new_queue,
    retry_exchange,
    retry_queues,
)
from app.config import get_settings
from app.consumer.errors import (
    PermanentProcessingError,
    TransientProcessingError,
)
from app.consumer.payment_service import PaymentService
from app.consumer.schemas import PaymentCreatedMessage
from app.consumer.webhook import send_webhook
from app.database import session_maker
from app.logger import get_logger
from app.schemas import WebhookPayload

logging.basicConfig(level=logging.INFO)
logger = get_logger("consumer")
settings = get_settings()

broker = RabbitBroker(settings.rabbitmq_url)

payment_service = PaymentService(session_maker)
app = FastStream(broker)


@app.after_startup
async def declare_topology():
    await broker.declare_exchange(main_exchange)
    await broker.declare_queue(payments_new_queue)

    await broker.declare_exchange(retry_exchange)
    for q in retry_queues:
        await broker.declare_queue(q)

    await broker.declare_exchange(dlx_exchange)
    await broker.declare_queue(dlq_queue)
    logger.info("Consumer topology declared, waiting for messages on 'payments.new'")


@broker.subscriber(payments_new_queue, main_exchange)
async def handle_new_payment(body: dict, message: RabbitMessage) -> None:
    attempt_number = get_attempt_number(message)

    # Валидируем контракт сообщения. Структурно сломанное сообщение никогда
    # не станет валидным, поэтому сразу уходит в DLQ без ретраев.
    try:
        event = PaymentCreatedMessage.model_validate(body)
    except ValidationError as exc:
        logger.error(
            "Message does not match the 'payment.new' contract"
            " (attempt %s), sending to DLQ: %s",
            attempt_number,
            exc,
        )
        await send_to_dlq(broker, body, attempt_number)
        return

    # Permanent/transient-ошибки классифицируются глубоко в стеке; здесь мы
    # только маршрутизируем их. Всё неожиданное трактуется как transient, чтобы
    # сообщение всё равно получило все ретраи, а не умерло молча.
    try:
        payment = await payment_service.process(event.payment_id)

        webhook_payload = WebhookPayload(
            payment_id=payment.id,
            status=payment.status,
            amount=payment.amount,
            currency=payment.currency,
            processed_at=payment.processed_at,
        )
        await send_webhook(payment.webhook_url, webhook_payload)

    except PermanentProcessingError as exc:
        logger.error(
            "Permanent error processing payment %s (attempt %s), sending to DLQ: %s",
            event.payment_id,
            attempt_number,
            exc,
        )
        await send_to_dlq(broker, body, attempt_number)

    except TransientProcessingError as exc:
        logger.warning(
            "Transient error processing payment %s (attempt %s/%s): %s",
            event.payment_id,
            attempt_number,
            settings.max_processing_retries,
            exc,
        )
        await route_transient_to_retry_or_dlq(broker, body, attempt_number)

    except Exception:
        logger.exception(
            "Unexpected error processing payment %s (attempt %s/%s)",
            event.payment_id,
            attempt_number,
            settings.max_processing_retries,
        )
        await route_transient_to_retry_or_dlq(broker, body, attempt_number)