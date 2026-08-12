from fastapi import HTTPException, Security, status
from fastapi.security import APIKeyHeader

from app.config import get_settings

api_key_header = APIKeyHeader(
    name="X-API-Key",
    auto_error=False,
    description=(
        "Статический API-ключ для доступа к API. Значение задаётся переменной "
        "окружения API_KEY."
    ),
)


async def verify_api_key(
    x_api_key: str | None = Security(api_key_header),
) -> None:
    settings = get_settings()
    if x_api_key is None or x_api_key != settings.api_key:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing X-API-Key header",
        )