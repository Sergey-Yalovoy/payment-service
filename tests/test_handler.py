from decimal import Decimal
from uuid import uuid4

import pytest

import app.consumer.handler as handler_module
from app.consumer.errors import InvalidMessageError, PaymentNotFoundError
from app.models import Currency, PaymentStatus
from app.schemas import WebhookPayload
from tests.conftest import make_message


class FakeBroker:
    def __init__(self):
        self.published = []

    async def publish(self, body, *, exchange=None, routing_key=None, headers=None):
        self.published.append(
            {"body": body, "exchange": exchange, "routing_key": routing_key, "headers": headers}
        )


def _fake_payment(status=PaymentStatus.SUCCEEDED):
    return type(
        "Payment",
        (),
        {
            "id": uuid4(),
            "status": status,
            "amount": Decimal("1000.00"),
            "currency": Currency.RUB,
            "webhook_url": "https://example.com/hook",
            "processed_at": None,
        },
    )()


@pytest.fixture
def fake_broker(monkeypatch):
    broker = FakeBroker()
    monkeypatch.setattr(handler_module, "broker", broker)
    return broker


def _valid_body() -> dict:
    return {"payment_id": str(uuid4()), "event_type": "payment.new"}


async def test_handle_success_acknowledges_without_publishing(fake_broker, monkeypatch):
    payment = _fake_payment()

    async def fake_process(payment_id):
        return payment

    sent = []

    async def fake_send(webhook_url, payload):
        sent.append((webhook_url, payload))

    monkeypatch.setattr(handler_module.payment_service, "process", fake_process)
    monkeypatch.setattr(handler_module, "send_webhook", fake_send)

    await handler_module.handle_new_payment(
        _valid_body(), make_message({"x-retry-count": "0"})
    )

    assert sent and sent[0][0] == "https://example.com/hook"
    assert isinstance(sent[0][1], WebhookPayload)
    assert sent[0][1].status is PaymentStatus.SUCCEEDED
    assert fake_broker.published == []  # nothing routed => implicit ACK


async def test_handle_invalid_message_goes_straight_to_dlq(fake_broker, monkeypatch):
    called = {}

    async def fake_process(payment_id):
        called["process"] = True

    async def fake_send(webhook_url, payload):
        called["send"] = True

    monkeypatch.setattr(handler_module.payment_service, "process", fake_process)
    monkeypatch.setattr(handler_module, "send_webhook", fake_send)

    # payment_id отсутствует / некорректный UUID
    await handler_module.handle_new_payment(
        {"payment_id": "not-a-uuid"}, make_message({"x-retry-count": "0"})
    )

    assert called == {}  # обработка/webhook не выполнялись
    assert len(fake_broker.published) == 1
    call = fake_broker.published[0]
    assert call["routing_key"] == "payments.new.dlq"  # DLQ, без ретраев


async def test_handle_invalid_message_dlq_even_on_high_attempt(fake_broker, monkeypatch):
    # Даже на последней доставке сломанный контракт не ретраится — сразу в DLQ.
    await handler_module.handle_new_payment(
        {"payment_id": "nope"}, make_message({"x-retry-count": "3"})
    )
    assert fake_broker.published[0]["routing_key"] == "payments.new.dlq"


async def test_handle_transient_error_routes_to_delay_queue(fake_broker, monkeypatch):
    async def fake_process(payment_id):
        raise PaymentNotFoundError("Payment not found")

    async def fake_send(webhook_url, payload):
        raise AssertionError("webhook must not be called on processing failure")

    monkeypatch.setattr(handler_module.payment_service, "process", fake_process)
    monkeypatch.setattr(handler_module, "send_webhook", fake_send)

    await handler_module.handle_new_payment(
        _valid_body(), make_message({"x-retry-count": "2"})  # попытка 3
    )

    call = fake_broker.published[0]
    assert call["routing_key"] == "retry.3"
    assert call["headers"] == {"x-retry-count": 3}


async def test_handle_transient_error_on_last_attempt_goes_to_dlq(fake_broker, monkeypatch):
    async def fake_process(payment_id):
        raise PaymentNotFoundError("Payment not found")

    monkeypatch.setattr(handler_module.payment_service, "process", fake_process)

    # Номер попытки = retry_count + 1 = 4  =>  бюджет исчерпан.
    await handler_module.handle_new_payment(
        _valid_body(), make_message({"x-retry-count": "3"})
    )

    call = fake_broker.published[0]
    assert call["routing_key"] == "payments.new.dlq"


async def test_handle_permanent_error_from_service_goes_to_dlq(fake_broker, monkeypatch):
    async def fake_process(payment_id):
        raise InvalidMessageError("contract mismatch")

    monkeypatch.setattr(handler_module.payment_service, "process", fake_process)

    await handler_module.handle_new_payment(
        _valid_body(), make_message({"x-retry-count": "0"})
    )

    call = fake_broker.published[0]
    assert call["routing_key"] == "payments.new.dlq"


async def test_handle_unexpected_error_treated_as_transient(fake_broker, monkeypatch):
    async def fake_process(payment_id):
        raise RuntimeError("boom - unexpected bug")

    monkeypatch.setattr(handler_module.payment_service, "process", fake_process)

    await handler_module.handle_new_payment(
        _valid_body(), make_message({"x-retry-count": "1"})
    )

    call = fake_broker.published[0]
    assert call["routing_key"] == "retry.2"  # ретраится, а не роняется


async def test_handle_webhook_failure_retries_message(fake_broker, monkeypatch):
    payment = _fake_payment()

    async def fake_process(payment_id):
        return payment

    from app.consumer.errors import WebhookDeliveryError

    async def fake_send(webhook_url, payload):
        raise WebhookDeliveryError("webhook down")

    monkeypatch.setattr(handler_module.payment_service, "process", fake_process)
    monkeypatch.setattr(handler_module, "send_webhook", fake_send)

    await handler_module.handle_new_payment(
        _valid_body(), make_message({"x-retry-count": "0"})
    )

    # Платёж прошёл, но webhook упал -> сообщение целиком ретраится.
    assert fake_broker.published[0]["routing_key"] == "retry.1"