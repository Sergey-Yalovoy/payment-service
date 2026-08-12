import os
from types import SimpleNamespace

import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

# Нужны app.config.Settings до импорта любого app-модуля.
os.environ.setdefault("API_KEY", "test-api-key")
os.environ.setdefault("DB_USER", "test-user")
os.environ.setdefault("DB_PASSWORD", "test-password")
os.environ.setdefault("DB_NAME", "test-db")


def pytest_addoption(parser):
    parser.addoption(
        "--run-e2e",
        action="store_true",
        default=False,
        help="Запускать e2e-тесты (требуют поднятый docker compose с api, rabbitmq, test-webhook)",
    )


def pytest_collection_modifyitems(config, items):
    """Без ``--run-e2e`` тесты, помеченные ``e2e``, пропускаются."""
    if not config.getoption("--run-e2e"):
        skip_e2e = pytest.mark.skip(
            reason="e2e-тесты требуют запущенный docker compose (добавьте --run-e2e)"
        )
        for item in items:
            if "e2e" in item.keywords:
                item.add_marker(skip_e2e)


@pytest_asyncio.fixture
async def session_factory():
    """In-memory async-фабрика сессий SQLite со схемой приложения."""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    factory = async_sessionmaker(engine, expire_on_commit=False)

    from app.database import Base
    from app import models  # noqa: F401  регистрирует модели в Base.metadata

    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    yield factory

    await engine.dispose()


@pytest_asyncio.fixture
async def created_payment(session_factory, payment_id="3f3f3f3f-1111-4aaa-8bbb-000000000001"):
    from app.models import Currency, Payment

    async with session_factory() as session:
        payment = Payment(
            id=payment_id,
            amount="1000.00",
            currency=Currency.RUB,
            description="test payment",
            idempotency_key="key-1",
            webhook_url="https://example.com/hook",
        )
        session.add(payment)
        await session.commit()
        await session.refresh(payment)
        return payment


def make_message(headers=None):
    """Минимальная заглушка вместо faststream RabbitMessage: используется только ``headers``."""
    return SimpleNamespace(headers=headers or {})