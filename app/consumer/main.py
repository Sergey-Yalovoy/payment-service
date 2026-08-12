import logging
import uuid
from datetime import datetime, timezone

from faststream import FastStream
from faststream.rabbit import RabbitBroker, RabbitMessage

from app.broker import (
    MAX_RETRIES,
    RETRY_HEADER,
    dlq_queue,
    dlx_exchange,
    main_exchange,
    payments_new_queue,
    retry_exchange,
    retry_queues,
)
from app.config import get_settings
from app.consumer.gateway import process_payment_via_gateway
from app.consumer.webhook import send_webhook
from app.database import session_maker
from app.logger import get_logger
from app.models import Payment, PaymentStatus
from app.schemas import WebhookPayload

logging.basicConfig(level=logging.INFO)
logger = get_logger("consumer")
settings = get_settings()
broker = RabbitBroker(settings.rabbitmq_url)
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


async def _route_to_retry_or_dlq(body: dict, attempt_number: int) -> None:
    """attempt_number is the attempt that just failed (1-based)."""
    if attempt_number <= MAX_RETRIES:
        logger.warning(
            f"Payment {body.get("payment_id")} processing failed (attempt {attempt_number}/{MAX_RETRIES}), scheduling retry"
        )
        await broker.publish(
            body,
            exchange=retry_exchange,
            routing_key=f"retry.{attempt_number}",
            headers={RETRY_HEADER: attempt_number},
        )
    else:
        logger.error(
            "Payment %s exhausted %s retries, sending to DLQ",
            body.get("payment_id"),
            MAX_RETRIES,
        )
        await broker.publish(
            body,
            exchange=dlx_exchange,
            routing_key="payments.new.dlq",
            headers={RETRY_HEADER: attempt_number},
        )


@broker.subscriber(payments_new_queue, main_exchange)
async def handle_new_payment(body: dict, message: RabbitMessage) -> None:
    retry_count = int((message.headers or {}).get(RETRY_HEADER, 0))
    attempt_number = retry_count + 1
    payment_id_str = body.get("payment_id")

    try:
        if payment_id_str is None:
            raise ValueError("Message body is missing 'payment_id'")

        async with session_maker() as session:
            payment = await session.get(Payment, uuid.UUID(payment_id_str))
            if payment is None:
                logger.error(f"Payment {payment_id_str} not found in DB, dropping message")
                return

            if payment.status == PaymentStatus.PENDING:
                success = await process_payment_via_gateway()
                payment.status = (
                    PaymentStatus.SUCCEEDED if success else PaymentStatus.FAILED
                )
                payment.processed_at = datetime.now(timezone.utc)
                await session.commit()
                await session.refresh(payment)
                logger.info(f"Payment {payment.id} processed -> {payment.status}")
            else:
                # Already processed on a previous (redelivered) attempt - idempotent,
                # just re-notify via webhook below without hitting the gateway again.
                logger.info(
                    f"Payment {payment.id} already in terminal status {payment.status}, skipping gateway call"
                )

            webhook_payload = WebhookPayload(
                payment_id=payment.id,
                status=payment.status,
                amount=payment.amount,
                currency=payment.currency,
                processed_at=payment.processed_at,
            )
            webhook_url = payment.webhook_url

        await send_webhook(webhook_url, webhook_payload)

    except Exception:
        logger.exception(
            f"Unhandled error processing payment {payment_id_str} (attempt {attempt_number})"
        )
        await _route_to_retry_or_dlq(body, attempt_number)
