from uuid import UUID

import pytest
from pydantic import ValidationError

from app.consumer.schemas import PAYMENT_NEW_EVENT_TYPE, PaymentCreatedMessage

VALID_UUID = "9f460e5e-6b5b-4a55-9e8a-56f1f7f00f01"


def valid_payload(**overrides) -> dict:
    payload = {"payment_id": VALID_UUID, "event_type": PAYMENT_NEW_EVENT_TYPE}
    payload.update(overrides)
    return payload


def test_valid_message_parses():
    event = PaymentCreatedMessage.model_validate(valid_payload())
    assert event.payment_id == UUID(VALID_UUID)
    assert event.event_type == PAYMENT_NEW_EVENT_TYPE


def test_event_type_defaults_to_payment_new():
    event = PaymentCreatedMessage.model_validate({"payment_id": VALID_UUID})
    assert event.event_type == PAYMENT_NEW_EVENT_TYPE


def test_extra_fields_are_ignored():
    # Сообщение со «снимком» платежа (amount, webhook_url, ...) не должно
    # ломать валидацию — лишние поля игнорируются, а не отвергаются.
    event = PaymentCreatedMessage.model_validate(
        {
            "payment_id": VALID_UUID,
            "amount": "1000.00",
            "currency": "RUB",
            "webhook_url": "https://example.com/hook",
            "idempotency_key": "key-1",
        }
    )
    assert event.payment_id == UUID(VALID_UUID)
    assert isinstance(event.model_dump(), dict)


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"payment_id": None},
        {"payment_id": ""},
        {"payment_id": "not-a-uuid"},
        {"payment_id": 42},
        valid_payload(event_type="payment.deleted"),  # unknown event type
        valid_payload(payment_id="hello"),
    ],
)
def test_invalid_payloads_fail_validation(payload):
    with pytest.raises(ValidationError):
        PaymentCreatedMessage.model_validate(payload)