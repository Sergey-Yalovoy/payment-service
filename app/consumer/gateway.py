import asyncio
import random

from app.config import get_settings


async def process_payment_via_gateway() -> bool:
    """Эмулирует вызов внешнего платёжного шлюза: занимает 2-5 секунд и
    успешен в 90% случаев.

    Возвращает True при успехе, False при (бизнес-)отказе.
    """
    settings = get_settings()
    delay = random.uniform(
        settings.gateway_min_delay_seconds, settings.gateway_max_delay_seconds
    )
    await asyncio.sleep(delay)
    return random.random() < settings.gateway_success_rate