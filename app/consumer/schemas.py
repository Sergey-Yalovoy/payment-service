"""Pydantic-контракты сообщений RabbitMQ, которые потребляет consumer."""

from typing import Literal
from uuid import UUID

from pydantic import BaseModel, Field

PAYMENT_NEW_EVENT_TYPE = "payment.new"


class PaymentCreatedMessage(BaseModel):
    """Контракт события ``payment.new``, публикуемого через outbox.

    model_validate - единственное место, где происходит валидация
    сообщения; любое несоответствие (нет payment_id, строка не-UUID, неизвестный
    event_type) падает на валидации и трактуется handler'ом как permanent-ошибка.
    """

    payment_id: UUID
    event_type: Literal[PAYMENT_NEW_EVENT_TYPE] = Field(
        default=PAYMENT_NEW_EVENT_TYPE
    )