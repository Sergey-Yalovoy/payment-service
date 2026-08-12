import httpx
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

from app.config import get_settings
from app.logger import get_logger
from app.schemas import WebhookPayload

logger = get_logger("consumer.webhook")

settings = get_settings()


@retry(
    reraise=True,
    stop=stop_after_attempt(settings.WEBHOOK_MAX_RETRIES),
    wait=wait_exponential(multiplier=1, min=1, max=10),
    retry=retry_if_exception_type((httpx.HTTPError,)),
)
async def _post_webhook(client: httpx.AsyncClient, url: str, body: dict) -> None:
    resp = await client.post(url, json=body, timeout=settings.webhook_timeout_seconds)
    resp.raise_for_status()


async def send_webhook(webhook_url: str, payload: WebhookPayload) -> bool:
    """Отправляет результат платежа на URL вебхука клиента"""
    body = payload.model_dump(mode="json")
    async with httpx.AsyncClient() as client:
        try:
            await _post_webhook(client, webhook_url, body)
            logger.info("Webhook delivered for payment %s", payload.payment_id)
            return True
        except Exception:
            logger.exception(
                "Webhook delivery failed after retries for payment %s", payload.payment_id
            )
            return False
