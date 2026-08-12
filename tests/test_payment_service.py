from datetime import datetime, timezone
from uuid import UUID, uuid4

import pytest

from app.consumer.errors import PaymentGatewayError, PaymentNotFoundError
from app.consumer.payment_service import PaymentService
from app.models import Currency, Payment, PaymentStatus


def _make_payment(session, payment_id=None, status=PaymentStatus.PENDING):
    payment = Payment(
        id=payment_id or uuid4(),
        amount="1000.00",
        currency=Currency.RUB,
        idempotency_key=f"key-{uuid4()}",
        webhook_url="https://example.com/hook",
        status=status,
    )
    session.add(payment)
    return payment


async def test_process_missing_payment_raises_not_found(session_factory):
    service = PaymentService(session_factory)

    with pytest.raises(PaymentNotFoundError):
        await service.process(UUID("00000000-0000-0000-0000-000000000000"))


async def test_process_gateway_success_marks_succeeded(session_factory, monkeypatch):
    async with session_factory() as session:
        payment = _make_payment(session)
        await session.commit()
        payment_id = payment.id

    async def fake_gateway() -> bool:
        return True

    monkeypatch.setattr(
        "app.consumer.payment_service.process_payment_via_gateway", fake_gateway
    )

    service = PaymentService(session_factory)
    result = await service.process(payment_id)

    assert result.status is PaymentStatus.SUCCEEDED
    assert isinstance(result.processed_at, datetime)

    # Persisted, not just in-memory.
    async with session_factory() as session:
        persisted = await session.get(Payment, payment_id)
        assert persisted.status is PaymentStatus.SUCCEEDED


async def test_process_gateway_decline_is_business_result_not_error(session_factory, monkeypatch):
    async with session_factory() as session:
        payment = _make_payment(session)
        await session.commit()
        payment_id = payment.id

    async def fake_gateway() -> bool:
        return False  # business decline, NOT an exception

    monkeypatch.setattr(
        "app.consumer.payment_service.process_payment_via_gateway", fake_gateway
    )

    result = await PaymentService(session_factory).process(payment_id)

    assert result.status is PaymentStatus.FAILED


async def test_process_gateway_exception_is_transient_error(session_factory, monkeypatch):
    async with session_factory() as session:
        payment = _make_payment(session)
        await session.commit()
        payment_id = payment.id

    async def fake_gateway() -> bool:
        raise TimeoutError("gateway timeout")

    monkeypatch.setattr(
        "app.consumer.payment_service.process_payment_via_gateway", fake_gateway
    )

    with pytest.raises(PaymentGatewayError):
        await PaymentService(session_factory).process(payment_id)

    # Платёж обязан остаться pending: результат неизвестен, частичного коммита нет.
    async with session_factory() as session:
        persisted = await session.get(Payment, payment_id)
        assert persisted.status is PaymentStatus.PENDING
        assert persisted.processed_at is None


async def test_process_idempotent_for_terminal_payment(session_factory, monkeypatch):
    async with session_factory() as session:
        payment = _make_payment(session, status=PaymentStatus.SUCCEEDED)
        payment.processed_at = datetime.now(timezone.utc)
        await session.commit()
        payment_id = payment.id

    calls = {"gateway": 0}

    async def fake_gateway() -> bool:
        calls["gateway"] += 1
        return True

    monkeypatch.setattr(
        "app.consumer.payment_service.process_payment_via_gateway", fake_gateway
    )

    result = await PaymentService(session_factory).process(payment_id)

    # Шлюз НЕ должен повторно списывать при передоставлении сообщения.
    assert calls["gateway"] == 0
    assert result.status is PaymentStatus.SUCCEEDED