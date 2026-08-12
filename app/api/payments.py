import uuid

from fastapi import APIRouter, Depends, Header, HTTPException, Path, Response, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth import verify_api_key
from app.database import get_session
from app.logger import get_logger
from app.schemas import PaymentCreateRequest, PaymentCreateResponse, PaymentResponse
from app.services.payment import PaymentService

logger = get_logger("api.payments")

router = APIRouter(
    prefix="/api/v1/payments",
    tags=["payments"],
    dependencies=[Depends(verify_api_key)],
)

UNPROCESSABLE_RESPONSE = {
    "description": "Тело запроса не соответствует схеме (Pydantic validation)",
    "content": {
        "application/json": {
            "example": {
                "detail": [
                    {
                        "type": "greater_than",
                        "loc": ["body", "amount"],
                        "msg": "Input should be greater than 0",
                        "input": "-5",
                    }
                ]
            }
        }
    },
}

UNAUTHORIZED_RESPONSE = {
    "description": "Отсутствует или некорректен заголовок X-API-Key",
    "content": {
        "application/json": {
            "example": {
                "detail": "Invalid or missing X-API-Key header",
            }
        }
    },
}


@router.post(
    "",
    response_model=PaymentCreateResponse,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Создать платёж",
    description=(
        "Создаёт платёж в статусе `pending`, в **той же транзакции** пишет событие "
        "в таблицу `outbox`, из которой outbox-relay публикует его в RabbitMQ. "
        "Consumer проводит платёж через эмулятор шлюза, обновляет статус в БД и "
        "отправляет webhook на `webhook_url`.\n\n"
        "### Идемпотентность\n"
        "Заголовок `Idempotency-Key` обязателен. Повторный запрос с тем же ключом "
        "НЕ создаёт дубликат: возвращается **200 OK** с уже существующим платёжом."
    ),
    responses={
        status.HTTP_200_OK: {
            "description": (
                "Платёж с таким Idempotency-Key уже существует - возвращён "
                "существующий (повторная обработка не запускается)"
            ),
            "model": PaymentCreateResponse,
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Заголовок Idempotency-Key отсутствует",
            "content": {
                "application/json": {
                    "example": {"detail": "Idempotency-Key header is required"}
                }
            },
        },
        status.HTTP_401_UNAUTHORIZED: UNAUTHORIZED_RESPONSE,
        status.HTTP_422_UNPROCESSABLE_CONTENT: UNPROCESSABLE_RESPONSE,
    },
)
async def create_payment(
        payload: PaymentCreateRequest,
        response: Response,
        session: AsyncSession = Depends(get_session),
        idempotency_key: str | None = Header(
            default=None,
            alias="Idempotency-Key",
            description=(
                "Ключ идемпотентности. Один и тот же ключ => один и тот же платёж."
            ),
        ),
):
    """Создать платёж.

    Принимает запрос на создание платежа, проверяет наличие `Idempotency-Key`
    и делегирует бизнес-логику в `PaymentService.create_payment`.

    Возврат:
    - **202 Accepted** - платёж создан, событие ушло в outbox на обработку;
    - **200 OK** - платёж с таким `Idempotency-Key` уже существовал,
      возвращается существующий объект.
    """
    if not idempotency_key:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Idempotency-Key header is required",
        )

    service = PaymentService(session)

    result, already_exists = await service.create_payment(
        payload=payload,
        idempotency_key=idempotency_key,
    )

    if already_exists:
        response.status_code = status.HTTP_200_OK

    return result


@router.get(
    "/{payment_id}",
    response_model=PaymentResponse,
    summary="Получить платёж",
    description=(
        "Возвращает платёж по его идентификатору. Статус обновляется "
        "consumer'ом асинхронно, поэтому сразу после создания стоит ожидать "
        "`pending`, а факт обработки (и `processed_at`) появится после "
        "прохождения платежа через очередь."
    ),
    responses={
        status.HTTP_200_OK: {
            "description": "Платёж найден",
            "model": PaymentResponse,
        },
        status.HTTP_401_UNAUTHORIZED: UNAUTHORIZED_RESPONSE,
        status.HTTP_404_NOT_FOUND: {
            "description": "Платёж с таким payment_id не существует",
            "content": {
                "application/json": {"example": {"detail": "Payment not found"}}
            },
        },
    },
)
async def get_payment(
        payment_id: uuid.UUID = Path(
            ...,
            description="UUID платежа (см. ответ POST /api/v1/payments)",
        ),
        session: AsyncSession = Depends(get_session),
):
    """Получить платёж.

    Читает платёж из БД. Отсутствующий платеж даёт 404.
    """
    service = PaymentService(session)

    payment = await service.get_payment(payment_id)

    if payment is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Payment not found",
        )

    return PaymentResponse.model_validate(payment)