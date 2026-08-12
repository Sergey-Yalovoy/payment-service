"""Бизнес-логика обработки платежа (вызов шлюза + обновление статуса).

Handler consumer'а только оркестрирует: валидирует сообщение, делегирует саму
обработку сюда, затем отправляет webhook.
"""

from datetime import datetime, timezone
from uuid import UUID

from sqlalchemy.ext.asyncio import async_sessionmaker

from app.consumer.errors import PaymentGatewayError, PaymentNotFoundError
from app.consumer.gateway import process_payment_via_gateway
from app.logger import get_logger
from app.models import Payment, PaymentStatus

logger = get_logger("consumer.payment_service")


class PaymentService:
    def __init__(self, session_factory: async_sessionmaker):
        self._session_factory = session_factory

    async def process(self, payment_id: UUID) -> Payment:
        """Загружает платёж, проводит его через шлюз, если он ещё pending,
        сохраняет терминальный статус и возвращает платёж.

        Идемпотентно для at-least-once доставки: если платёж уже в терминальном
        статусе (предыдущая передоставленная попытка его обработала), шлюз
        повторно не вызывается - платёж возвращается как есть.
        """
        async with self._session_factory() as session:
            payment = await session.get(Payment, payment_id)

            if payment is None:
                raise PaymentNotFoundError(f"Payment {payment_id} not found")

            if payment.status != PaymentStatus.PENDING:
                logger.info(
                    "Payment %s already in terminal status %s, skipping gateway call",
                    payment.id,
                    payment.status,
                )
                return payment

            try:
                success = await process_payment_via_gateway()
            except Exception as exc:
                raise PaymentGatewayError(
                    f"Gateway call failed for payment {payment_id}"
                ) from exc

            payment.status = (
                PaymentStatus.SUCCEEDED if success else PaymentStatus.FAILED
            )
            payment.processed_at = datetime.now(timezone.utc)
            await session.commit()
            await session.refresh(payment)
            logger.info("Payment %s processed -> %s", payment.id, payment.status)

            return payment
