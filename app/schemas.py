import uuid
from datetime import datetime
from decimal import Decimal
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, HttpUrl

from app.models import Currency, PaymentStatus


class PaymentCreateRequest(BaseModel):
    amount: Decimal = Field(gt=0, description="Payment amount, must be positive")
    currency: Currency
    description: str | None = Field(default=None, max_length=1000)
    metadata: dict[str, Any] | None = Field(default=None, description="Arbitrary metadata")
    webhook_url: HttpUrl = Field(description="URL to notify with the payment result")


class PaymentCreateResponse(BaseModel):
    payment_id: uuid.UUID = Field(description="Идентификатор созданного платежа")
    status: PaymentStatus = Field(description="Текущий статус платежа")
    created_at: datetime = Field(description="Момент создания платежа (UTC)")


class PaymentResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID = Field(
        serialization_alias="payment_id",
        description="Идентификатор платежа",
    )
    amount: Decimal = Field(description="Сумма платежа")
    currency: Currency = Field(description="Валюта платежа")
    description: str | None = Field(description="Описание платежа")
    metadata: dict[str, Any] | None = Field(
        validation_alias="meta_data",
        description="Произвольные метаданные, переданные при создании",
    )
    status: PaymentStatus = Field(description="Текущий статус платежа")
    idempotency_key: str = Field(description="Ключ идемпотентности запроса")
    webhook_url: str = Field(
        description="URL, на который отправляется webhook-уведомление о результате"
    )
    created_at: datetime = Field(description="Момент создания платежа (UTC)")
    processed_at: datetime | None = Field(
        description="Момент обработки платежа (UTC), null пока платёж в status=pending"
    )


class WebhookPayload(BaseModel):
    payment_id: uuid.UUID
    status: PaymentStatus
    amount: Decimal
    currency: Currency
    processed_at: datetime | None
