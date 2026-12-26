import json
import logging
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP

from fastapi import APIRouter, Depends, Header, Request
from pydantic import BaseModel, Field
from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.db import get_db
from app.core.errors import BadRequestError, NotFoundError
from app.orders.models import Order
from app.payments.models import PaymentEvent
from app.payments.signature import verify_webhook_signature

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/payments", tags=["payments"])


class PaymentWebhookData(BaseModel):
    order_id: str = Field(min_length=1, max_length=36)
    amount: Decimal | float | int | str


class PaymentWebhookPayload(BaseModel):
    id: str = Field(min_length=1, max_length=128)
    type: str = Field(min_length=1, max_length=64)
    data: PaymentWebhookData


class PaymentWebhookResponse(BaseModel):
    received: bool = True
    duplicate: bool = False
    order_id: str | None = None
    paid: bool = False


def _to_money(value: Decimal | float | int | str) -> Decimal:
    try:
        return Decimal(str(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    except (InvalidOperation, ValueError) as exc:
        raise BadRequestError("Invalid payment amount", code="INVALID_AMOUNT") from exc


@router.post("/webhook", response_model=PaymentWebhookResponse)
async def payment_webhook(
    request: Request,
    x_signature: str | None = Header(default=None, alias="X-Signature"),
    db: AsyncSession = Depends(get_db),
) -> PaymentWebhookResponse:
    raw_body = await request.body()
    # Verify HMAC-SHA256 signature over raw bytes BEFORE trusting/parsing the payload.
    verify_webhook_signature(raw_body=raw_body, signature_header=x_signature)

    try:
        parsed_json = json.loads(raw_body.decode("utf-8"))
        event = PaymentWebhookPayload.model_validate(parsed_json)
    except Exception as exc:
        raise BadRequestError("Invalid webhook JSON payload", code="INVALID_WEBHOOK_PAYLOAD") from exc

    if event.type != "payment.succeeded":
        return PaymentWebhookResponse(received=True, duplicate=False, paid=False)

    event_id = event.id
    order_id = event.data.order_id
    amount = _to_money(event.data.amount)

    # Lock order row first for consistency with order/dispatch transactions.
    order = (
        await db.execute(select(Order).where(Order.id == order_id).with_for_update())
    ).scalar_one_or_none()
    if order is None:
        raise NotFoundError("Order not found for payment webhook", code="ORDER_NOT_FOUND")

    existing_event = (
        await db.execute(select(PaymentEvent.id).where(PaymentEvent.id == event_id))
    ).scalar_one_or_none()
    if existing_event is not None:
        await db.rollback()
        logger.info("payment.webhook.duplicate event_id=%s order_id=%s", event_id, order_id)
        return PaymentWebhookResponse(
            received=True, duplicate=True, order_id=order_id, paid=order_id is not None
        )

    expected_total = Decimal(str(order.total)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    if amount != expected_total:
        await db.rollback()
        logger.warning(
            "payment.webhook.amount_mismatch event_id=%s order_id=%s got=%s expected=%s",
            event_id,
            order_id,
            amount,
            expected_total,
        )
        raise BadRequestError(
            "Payment amount does not match order total",
            code="AMOUNT_MISMATCH",
            details={"expected": float(expected_total), "received": float(amount)},
        )

    db.add(
        PaymentEvent(
            id=event_id,
            event_type=event.type,
            order_id=order_id,
            amount=amount,
        )
    )
    if order.paid_at is None:
        db_now = (await db.execute(text("SELECT clock_timestamp()"))).scalar_one()
        order.paid_at = db_now

    try:
        await db.commit()
    except IntegrityError:
        # Concurrent replay with identical event_id
        await db.rollback()
        return PaymentWebhookResponse(received=True, duplicate=True, order_id=order_id, paid=True)

    logger.info("payment.succeeded event_id=%s order_id=%s amount=%s", event_id, order_id, amount)
    return PaymentWebhookResponse(received=True, duplicate=False, order_id=order_id, paid=True)
