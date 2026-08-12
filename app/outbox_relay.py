import asyncio
import logging
from datetime import datetime, timezone

from faststream.rabbit import RabbitBroker
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.broker import main_exchange, payments_new_queue
from app.config import get_settings
from app.database import session_maker
from app.models import Outbox, OutboxStatus

logger = logging.getLogger("outbox_relay")
settings = get_settings()


async def _publish_batch(session: AsyncSession, broker: RabbitBroker) -> int:
    """Selects a batch of pending outbox rows with FOR UPDATE SKIP LOCKED so that
    (in a future multi-instance deployment) several relay workers never race on
    the same row, publishes each to RabbitMQ, and marks it as published.
    """
    result = await session.execute(
        select(Outbox)
        .where(Outbox.status == OutboxStatus.PENDING)
        .order_by(Outbox.created_at)
        .limit(settings.outbox_batch_size)
        .with_for_update(skip_locked=True)
    )
    rows = result.scalars().all()

    for row in rows:
        await broker.publish(
            row.payload,
            exchange=main_exchange,
            routing_key=payments_new_queue.routing_key,
        )
        row.status = OutboxStatus.PUBLISHED
        row.published_at = datetime.now(timezone.utc)
        logger.info(f"Published outbox event {row.id} ({row.event_type})")

    if rows:
        await session.commit()
    else:
        await session.rollback()

    return len(rows)


async def outbox_relay_loop(broker: RabbitBroker, stop_event: asyncio.Event) -> None:
    """Background task started alongside the FastAPI app. Runs forever until
    stop_event is set, polling the outbox table and relaying new events.
    """
    logger.info(f"Outbox relay started (interval={settings.outbox_poll_interval_seconds}s)", )
    while not stop_event.is_set():
        try:
            async with session_maker() as session:
                published = await _publish_batch(session, broker)
            if not published:
                await asyncio.sleep(settings.outbox_poll_interval_seconds)
        except Exception:
            logger.exception("Outbox relay iteration failed, retrying after backoff")
            await asyncio.sleep(settings.outbox_poll_interval_seconds * 4)
