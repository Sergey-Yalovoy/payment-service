"""Тестовый приёмник webhook.

Отдельный процесс, который логирует все входящие POST-запросы - ровно те, что
consumer отправляет в конце обработки через `app.consumer.webhook.send_webhook`.

Запуск:
    uvicorn app.test_webhook:app --port 8800

Чтобы consumer слал уведомления сюда, укажи адрес в `webhook_url` при создании
платежа. Внутри docker compose consumer работает в отдельном контейнере,
поэтому используй сетевой адрес сервиса: http://test-webhook:8800/webhook
(для локального запуска consumer'а на хосте подойдёт http://localhost:8800/webhook)
"""

from typing import Any

from fastapi import FastAPI, Request

from app.logger import get_logger

logger = get_logger("test_webhook")

app = FastAPI(title="Test webhook receiver")

RECEIVED: list[dict[str, Any]] = []


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/received")
async def received():
    """Все принятые webhook-запросы — используется e2e-тестом (tests/test_e2e.py)."""
    return {"received": RECEIVED}


@app.post("/webhook")
async def receive_webhook(request: Request):
    body = await request.json()

    RECEIVED.append(body)

    logger.info(
        "Incoming webhook request: headers=%s body=%s",
        dict(request.headers),
        body,
    )

    return {"ok": True}