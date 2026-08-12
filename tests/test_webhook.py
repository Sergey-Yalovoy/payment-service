import pytest

from app.consumer.errors import WebhookDeliveryError
from app.consumer.webhook import send_webhook
from app.models import Currency, PaymentStatus
from app.schemas import WebhookPayload


def _payload():
    from decimal import Decimal

    return WebhookPayload(
        payment_id="3f3f3f3f-1111-4aaa-8bbb-000000000001",
        status=PaymentStatus.SUCCEEDED,
        amount=Decimal("1000.00"),
        currency=Currency.RUB,
        processed_at=None,
    )


async def test_send_webhook_success(monkeypatch):
    class FakeResponse:
        def raise_for_status(self):
            return None

    class FakeClient:
        def __init__(self, *args, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return None

        async def post(self, url, json=None, timeout=None):
            return FakeResponse()

    monkeypatch.setattr("app.consumer.webhook.httpx.AsyncClient", FakeClient)

    await send_webhook("https://example.com/hook", _payload())


async def test_send_webhook_http_error_raises_webhook_delivery_error(monkeypatch):
    import httpx

    class FakeResponse:
        status_code = 500

        def raise_for_status(self):
            raise httpx.HTTPStatusError(
                "500 Internal Server Error",
                request=httpx.Request("POST", "https://example.com/hook"),
                response=httpx.Response(500),
            )

    class FakeClient:
        def __init__(self, *args, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return None

        async def post(self, url, json=None, timeout=None):
            return FakeResponse()

    monkeypatch.setattr("app.consumer.webhook.httpx.AsyncClient", FakeClient)

    with pytest.raises(WebhookDeliveryError):
        await send_webhook("https://example.com/hook", _payload())


async def test_send_webhook_transport_error_raises_webhook_delivery_error(monkeypatch):
    import httpx

    class FakeClient:
        def __init__(self, *args, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return None

        async def post(self, url, json=None, timeout=None):
            raise httpx.ConnectTimeout("no route to host")

    monkeypatch.setattr("app.consumer.webhook.httpx.AsyncClient", FakeClient)

    with pytest.raises(WebhookDeliveryError):
        await send_webhook("https://example.com/hook", _payload())