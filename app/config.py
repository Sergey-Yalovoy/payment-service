from functools import lru_cache
from pathlib import Path

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

BASE_DIR = Path(__file__).resolve().parent.parent
print(BASE_DIR)

class Settings(BaseSettings):
    # Приложение
    log_level: str = Field(default="INFO", alias="LOG_LEVEL")
    api_key: str = Field(..., alias="API_KEY")

    # База данных
    db_user: str = Field(..., alias="DB_USER")
    db_password: SecretStr = Field(..., alias="DB_PASSWORD")
    db_host: str = Field(default="localhost", alias="DB_HOST")
    db_port: int = Field(default=5432, alias="DB_PORT")
    db_name: str = Field(..., alias="DB_NAME")
    db_echo: bool = Field(default=False, alias="DB_ECHO")

    # RabbitMQ
    rabbitmq_user: str = Field(default="guest", alias="RABBITMQ_USER")
    rabbitmq_password: SecretStr = Field(
        default=SecretStr("guest"),
        alias="RABBITMQ_PASSWORD",
    )
    rabbitmq_host: str = Field(default="localhost", alias="RABBITMQ_HOST")
    rabbitmq_port: int = Field(default=5672, alias="RABBITMQ_PORT")
    rabbitmq_vhost: str = Field(default="/", alias="RABBITMQ_VHOST")

    # Outbox Relay
    outbox_poll_interval_seconds: float = Field(
        default=0.5,
        alias="OUTBOX_POLL_INTERVAL_SECONDS",
    )
    outbox_batch_size: int = Field(
        default=20,
        alias="OUTBOX_BATCH_SIZE",
    )

    # Эмуляция платёжного шлюза
    gateway_min_delay_seconds: float = Field(
        default=2,
        alias="GATEWAY_MIN_DELAY_SECONDS",
    )
    gateway_max_delay_seconds: float = Field(
        default=5,
        alias="GATEWAY_MAX_DELAY_SECONDS",
    )
    gateway_success_rate: float = Field(
        default=0.9,
        alias="GATEWAY_SUCCESS_RATE",
    )
    max_processing_retries: int = Field(
        default=3,
        alias="MAX_PROCESSING_RETRIES",
    )

    # Доставка webhook
    webhook_timeout_seconds: float = Field(
        default=3,
        alias="WEBHOOK_TIMEOUT_SECONDS",
    )

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        populate_by_name=True,
    )

    @property
    def db_url(self) -> str:
        password = self.db_password.get_secret_value()

        return (
            f"postgresql+asyncpg://"
            f"{self.db_user}:{password}@"
            f"{self.db_host}:{self.db_port}/"
            f"{self.db_name}"
        )

    @property
    def rabbitmq_url(self) -> str:
        password = self.rabbitmq_password.get_secret_value()

        return (
            f"amqp://"
            f"{self.rabbitmq_user}:{password}@"
            f"{self.rabbitmq_host}:{self.rabbitmq_port}/"
            f"{self.rabbitmq_vhost.lstrip('/')}"
        )


@lru_cache
def get_settings() -> Settings:
    return Settings()