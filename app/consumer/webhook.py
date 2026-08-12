"""Доставка webhook.

Сознательно без ретраев внутри: результат платежа - это один HTTP POST с
коротким timeout. Если доставка не удалась, поднимается
*: class: WebhookDeliveryError, а ретраи берёт на себя политика RabbitMQ

Благодаря идемпотентности consumer'а 
передоставленное сообщение никогда не спишет платёж повторно - оно просто
переотправит webhook с уже известным результатом.
"""

import httpx

from app.config import get_settings
from app.consumer.errors import WebhookDeliveryError
from app.logger import get_logger
from app.schemas import WebhookPayload

logger = get_logger("consumer.webhook")
settings = get_settings()


async def send_webhook(webhook_url: str, payload: WebhookPayload) -> None:
    """Отправляет результат платежа POST'ом на webhook_url. При любой
    ошибке - бросает исключение.
    """
    body = payload.model_dump(mode="json")
    try:
        async with httpx.AsyncClient() as client:
            response = await client.post(
                webhook_url,
                json=body,
                timeout=settings.webhook_timeout_seconds,
            )
            response.raise_for_status()
    except httpx.HTTPError as exc:
        raise WebhookDeliveryError(
            f"Webhook delivery failed for payment {payload.payment_id}"
        ) from exc

    logger.info("Webhook delivered for payment %s", payload.payment_id)