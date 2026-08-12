from uuid import UUID

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Outbox, OutboxStatus, Payment
from app.schemas import PaymentCreateRequest, PaymentCreateResponse


class PaymentService:
    def __init__(self, session: AsyncSession):
        self.session = session

    async def _get_existing(self, idempotency_key: str) -> Payment | None:
        existing_result = await self.session.execute(select(Payment).where(
            Payment.idempotency_key == idempotency_key
        ))
        return existing_result.scalars().first()

    async def create_payment(
            self,
            payload: PaymentCreateRequest,
            idempotency_key: str,
    ) -> tuple[PaymentCreateResponse, bool]:
        try:
            async with self.session.begin():
                existing = await self._get_existing(idempotency_key)
                if existing is not None:
                    return (
                        PaymentCreateResponse(
                            payment_id=existing.id,
                            status=existing.status,
                            created_at=existing.created_at,
                        ),
                        True,
                    )

                payment = Payment(
                    amount=payload.amount,
                    currency=payload.currency,
                    description=payload.description,
                    meta_data=payload.metadata,
                    idempotency_key=idempotency_key,
                    webhook_url=str(payload.webhook_url),
                )

                self.session.add(payment)

                await self.session.flush()

                outbox_event = Outbox(
                    event_type="payment.new",
                    payload={
                        "payment_id": str(payment.id),
                        "amount": str(payment.amount),
                        "currency": payment.currency.value,
                        "description": payment.description,
                        "metadata": payment.meta_data,
                        "webhook_url": payment.webhook_url,
                        "idempotency_key": payment.idempotency_key,
                    },
                    status=OutboxStatus.PENDING,
                )

                self.session.add(outbox_event)

                result = PaymentCreateResponse(
                    payment_id=payment.id,
                    status=payment.status,
                    created_at=payment.created_at,
                )

            return result, False

        except IntegrityError:
            await self.session.rollback()

            existing = await self._get_existing(idempotency_key)

            return (
                PaymentCreateResponse(
                    payment_id=existing.id,
                    status=existing.status,
                    created_at=existing.created_at,
                ),
                True,
            )

    async def get_payment(self, payment_id: UUID) -> Payment | None:
        return await self.session.get(Payment, payment_id)
