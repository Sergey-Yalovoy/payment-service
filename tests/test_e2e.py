"""E2E-тесты против живого docker-стека (требуют ``--run-e2e``).

Повторяют ручную проверку через реальные RabbitMQ/Postgres/API:

* happy path: платёж создаётся через API, consumer проводит его через шлюз,
  статус становится ``succeeded``, webhook реально доходит до приёмника;
* retry -> DLQ: недоступный webhook гоняет сообщение через ``retry.1/2/3``,
  после исчерпания бюджета сообщение ложится в ``payments.dlq``.

Запуск (предварительно: ``docker compose up --build``):

    poetry run pytest tests/test_e2e.py --run-e2e -v

Без ``--run-e2e`` тесты пропускаются (см. tests/conftest.py).
"""

import asyncio
import json
import os
from pathlib import Path
from uuid import uuid4

import httpx
import pytest
from dotenv import dotenv_values

pytestmark = pytest.mark.e2e

_ROOT = Path(__file__).resolve().parent.parent
_ENV = dotenv_values(_ROOT / ".env")

E2E_API_URL = os.environ.get("E2E_API_URL", "http://localhost:8000")
E2E_API_KEY = (
    os.environ.get("E2E_API_KEY")
    or _ENV.get("API_KEY")
    or "your-api-key"
)
E2E_RABBITMQ_URL = os.environ.get("E2E_RABBITMQ_URL", "http://localhost:15672")
E2E_RABBITMQ_USER = os.environ.get("E2E_RABBITMQ_USER", "guest")
E2E_RABBITMQ_PASSWORD = os.environ.get("E2E_RABBITMQ_PASSWORD", "guest")
# Приёмник webhook как его видит сам тест (с хоста через опубликованный порт).
E2E_WEBHOOK_RECEIVER_URL = os.environ.get(
    "E2E_WEBHOOK_RECEIVER_URL", "http://localhost:8800"
)
# Адрес приёмника webhook, который consumer (в контейнере) использует в webhook_url.
E2E_CONSUMER_WEBHOOK_URL = os.environ.get(
    "E2E_CONSUMER_WEBHOOK_URL", "http://test-webhook:8800/webhook"
)


@pytest.fixture(scope="module")
def live_stack():
    """Skip-гард: e2e требует запущенный docker compose (api + rabbitmq)."""
    checks = [
        (f"{E2E_API_URL}/health", None),
        (f"{E2E_WEBHOOK_RECEIVER_URL}/health", None),
        (
            f"{E2E_RABBITMQ_URL}/api/overview",
            (E2E_RABBITMQ_USER, E2E_RABBITMQ_PASSWORD),
        ),
    ]
    for url, auth in checks:
        try:
            response = httpx.get(url, auth=auth, timeout=3)
            response.raise_for_status()
        except Exception as exc:  # noqa: BLE001 - skip, а не падать
            pytest.skip(f"Е2Е-стек недоступен ({url}): {exc}")

    yield


def _api_headers() -> dict:
    return {"X-API-Key": E2E_API_KEY, "Content-Type": "application/json"}


async def _create_payment(
    client: httpx.AsyncClient, webhook_url: str, amount: float, idempotency_key: str
) -> str:
    response = await client.post(
        f"{E2E_API_URL}/api/v1/payments",
        headers={** _api_headers(), "Idempotency-Key": idempotency_key},
        json={
            "amount": amount,
            "currency": "RUB",
            "description": "e2e test",
            "webhook_url": webhook_url,
        },
    )
    assert response.status_code == 202, response.text
    return response.json()["payment_id"]


async def _get_payment(client: httpx.AsyncClient, payment_id: str) -> dict:
    response = await client.get(
        f"{E2E_API_URL}/api/v1/payments/{payment_id}",
        headers={"X-API-Key": E2E_API_KEY},
    )
    assert response.status_code == 200, response.text
    return response.json()


async def _terminal_payment(client: httpx.AsyncClient, payment_id: str) -> dict | None:
    """Платёж, когда он уже в терминальном статусе (иначе None)."""
    payment = await _get_payment(client, payment_id)
    return payment if payment["status"] in {"succeeded", "failed"} else None


async def _received_webhook(client: httpx.AsyncClient, payment_id: str) -> dict | None:
    response = await client.get(f"{E2E_WEBHOOK_RECEIVER_URL}/received", timeout=5)
    response.raise_for_status()
    for payload in response.json()["received"]:
        if payload.get("payment_id") == payment_id:
            return payload
    return None


async def _poll_until(condition, timeout: float, interval: float = 0.5):
    """Ждёт, пока condition() вернёт непустой результат, или падает по таймауту."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while True:
        result = await condition()
        if result:
            return result
        if loop.time() >= deadline:
            pytest.fail(f"Condition not met within {timeout}s")
        await asyncio.sleep(interval)


async def _pull_dlq_message() -> dict | None:
    """Достаёт ОДНО сообщение из payments.dlq (ack'ая его) и возвращает payload."""
    async with httpx.AsyncClient(
        auth=(E2E_RABBITMQ_USER, E2E_RABBITMQ_PASSWORD), timeout=5
    ) as client:
        response = await client.post(
            f"{E2E_RABBITMQ_URL}/api/queues/%2F/payments.dlq/get",
            json={
                "count": 1,
                "ackmode": "ack_requeue_false",
                "encoding": "auto",
                "truncate": 65536,
            },
        )
        response.raise_for_status()
        messages = response.json()
        if not messages:
            return None
        payload = messages[0]["payload"]
        # Management API отдаёт payload строкой даже для JSON-сообщений.
        if isinstance(payload, str):
            try:
                payload = json.loads(payload)
            except json.JSONDecodeError:
                return None
        return payload if isinstance(payload, dict) else None


async def test_end_to_end_webhook_delivered(live_stack):
    """Создаём платёж -> статус succeeded -> webhook реально пришёл на приёмник."""
    idempotency_key = f"e2e-happy-{uuid4()}"

    async with httpx.AsyncClient(timeout=10) as client:
        payment_id = await _create_payment(
            client,
            webhook_url=E2E_CONSUMER_WEBHOOK_URL,
            amount=1000.00,
            idempotency_key=idempotency_key,
        )

        payment = await _poll_until(
            lambda: _terminal_payment(client, payment_id), timeout=30
        )

        # Платёж сам провёлся через шлюз (2-5s) и дошёл до SUCCEEDED.
        assert payment["status"] == "succeeded", payment

        # webhook с известным результатом реально дошёл до приёмника.
        webhook = await _poll_until(
            lambda: _received_webhook(client, payment_id), timeout=10
        )
        assert webhook["payment_id"] == payment_id
        assert webhook["status"] == "succeeded"


async def test_webhook_failure_retries_then_dlq(live_stack):
    """Недоступный webhook -> ретраи 1/2/3 -> сообщение падает в payments.dlq."""
    idempotency_key = f"e2e-retry-{uuid4()}"

    async with httpx.AsyncClient(timeout=10) as client:
        # Имя `webhook-down` не резолвится из контейнера consumer -> ConnectError.
        payment_id = await _create_payment(
            client,
            webhook_url="http://webhook-down:9999/hook",
            amount=2000.00,
            idempotency_key=idempotency_key,
        )

        # Платёж всё равно проведён шлюзом -> SUCCEEDED (webhook не при чём).
        payment = await _poll_until(
            lambda: _terminal_payment(client, payment_id), timeout=30
        )
        assert payment["status"] == "succeeded", payment

        # Webhook не дошёл, бюджет ретраев (2+4+8s + попытки) исчерпан -> DLQ.
        # Таймаут с запасом под весь цикл ретраев.
        payload = await _poll_until(_pull_dlq_message, timeout=90, interval=3)
        print(payload)
        assert payload["payment_id"] == payment_id