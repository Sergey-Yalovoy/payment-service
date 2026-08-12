import asyncio
from contextlib import asynccontextmanager

from fastapi import FastAPI
from faststream.rabbit import RabbitBroker

from app.api.payments import router as payments_router
from app.broker.topology import declare_topology
from app.config import get_settings
from app.logger import get_logger
from app.outbox_relay import outbox_relay_loop

settings = get_settings()
logger = get_logger('api')

broker = RabbitBroker(settings.rabbitmq_url)


@asynccontextmanager
async def lifespan(app: FastAPI):
    await broker.connect()
    await declare_topology(broker)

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
