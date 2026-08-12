import asyncio
from contextlib import asynccontextmanager

from fastapi import FastAPI
from faststream.rabbit import RabbitBroker

from app.api.payments import router as payments_router
from app.broker.topology import (
    dlq_queue,
    dlx_exchange,
    main_exchange,
    payments_new_queue,
    retry_exchange,
    retry_queues,
)
from app.config import get_settings
from app.logger import get_logger
from app.outbox_relay import outbox_relay_loop

settings = get_settings()
logger = get_logger('api')

broker = RabbitBroker(settings.rabbitmq_url)


async def _declare_topology(broker: RabbitBroker) -> None:
    """Идемпотентно объявляет все exchange'и/очереди, используемые системой.
    И API (публикатор), и consumer объявляют одинаковую топологию при старте,
    чтобы сервис работал независимо от того, какой процесс поднимется первым.
    """
    await broker.declare_exchange(main_exchange)
    await broker.declare_queue(payments_new_queue)

    await broker.declare_exchange(retry_exchange)
    for q in retry_queues:
        await broker.declare_queue(q)

    await broker.declare_exchange(dlx_exchange)
    await broker.declare_queue(dlq_queue)


@asynccontextmanager
async def lifespan(app: FastAPI):
    await broker.connect()
    await _declare_topology(broker)

    stop_event = asyncio.Event()
    relay_task = asyncio.create_task(outbox_relay_loop(broker, stop_event))
    logger.info("API startup complete")

    try:
        yield
    finally:
        stop_event.set()
        relay_task.cancel()
        try:
            await relay_task
        except asyncio.CancelledError:
            pass
        await broker.close()
        logger.info("API shutdown complete")


app = FastAPI(
    title="Сервис обработки платежей",
    description="Асинхронный микросервис обработки платежей, использующий паттерн Outbox,"
    "воркер на базе RabbitMQ и уведомления через вебхуки.",
    version="1.0.0",
    lifespan=lifespan,
)

app.include_router(payments_router)


@app.get("/health", tags=["health"])
async def health():
    return {"status": "ok"}
