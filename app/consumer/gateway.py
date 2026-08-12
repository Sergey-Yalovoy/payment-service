import asyncio
import random

from app.config import get_settings


async def process_payment_via_gateway() -> bool:
    """Emulates calling an external payment gateway: takes 2-5 seconds and
    succeeds ~90% of the time.

    Returns True on success, False on a (business) decline.
    """
    settings = get_settings()
    delay = random.uniform(
        settings.gateway_min_delay_seconds, settings.gateway_max_delay_seconds
    )
    await asyncio.sleep(delay)
    return random.random() < settings.gateway_success_rate
