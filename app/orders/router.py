from fastapi import APIRouter, Depends, Header, Response, status
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth.models import User, UserRole
from app.auth.security import get_current_user, require_roles
from app.core.db import get_db
from app.core.errors import BadRequestError
from app.core.redis import get_redis
from app.orders.schemas import CreateOrderRequest, OrderResponse, UpdateOrderStatusRequest
from app.orders.service import create_order, get_order_for_user, update_order_status

router = APIRouter(prefix="/api/orders", tags=["orders"])


@router.post("", response_model=OrderResponse, status_code=status.HTTP_201_CREATED)
async def create_order_endpoint(
    payload: CreateOrderRequest,
    response: Response,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    customer: User = Depends(require_roles(UserRole.CUSTOMER)),
    db: AsyncSession = Depends(get_db),
) -> OrderResponse:
    if idempotency_key is None or not idempotency_key.strip():
        raise BadRequestError(
            "Idempotency-Key header is required",
            code="IDEMPOTENCY_KEY_REQUIRED",
        )
    key = idempotency_key.strip()
    if len(key) > 128:
        raise BadRequestError(
            "Idempotency-Key must be at most 128 characters",
            code="INVALID_IDEMPOTENCY_KEY",
        )

    order, created = await create_order(
        db=db,
        customer=customer,
        payload=payload,
        idempotency_key=key,
    )
    if not created:
        response.status_code = status.HTTP_200_OK
    return order


@router.get("/{order_id}", response_model=OrderResponse)
async def get_order_endpoint(
    order_id: str,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> OrderResponse:
    return await get_order_for_user(db=db, order_id=order_id, user=user)


@router.post("/{order_id}/status", response_model=OrderResponse)
async def update_order_status_endpoint(
    order_id: str,
    payload: UpdateOrderStatusRequest,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
    redis: Redis = Depends(get_redis),
) -> OrderResponse:
    return await update_order_status(
        db=db,
        redis=redis,
        order_id=order_id,
        target_status=payload.status,
        actor=user,
    )
