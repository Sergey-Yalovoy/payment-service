import uuid

from fastapi import APIRouter, Depends, Header, HTTPException, Response, status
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


@router.post(
    "",
    response_model=PaymentCreateResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
async def create_payment(
        payload: PaymentCreateRequest,
        response: Response,
        session: AsyncSession = Depends(get_session),
        idempotency_key: str | None = Header(
            default=None,
            alias="Idempotency-Key",
        ),
):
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
)
async def get_payment(
        payment_id: uuid.UUID,
        session: AsyncSession = Depends(get_session),
):
    service = PaymentService(session)

    payment = await service.get_payment(payment_id)

    if payment is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Payment not found",
        )

    return PaymentResponse.model_validate(payment)
