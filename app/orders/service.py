import hashlib
import json
from collections.abc import Awaitable, Callable
from decimal import Decimal, ROUND_HALF_UP
from uuid import uuid4

from redis.asyncio import Redis
from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth.models import Restaurant, User, UserRole
from app.core.errors import ConflictError, ForbiddenError, NotFoundError
from app.orders.models import Order, OrderStatus
from app.orders.schemas import CreateOrderRequest, DropLocationInput, OrderResponse
from app.orders.state_machine import validate_order_transition

# Optional hooks registered by Phase 5 (dispatch) and Phase 6 (tracking)
OrderReadyHook = Callable[[Redis, str], Awaitable[None]]
OrderReleaseHook = Callable[[AsyncSession, Order], Awaitable[None]]
OrderStatusHook = Callable[[Redis, Order], Awaitable[None]]

_order_ready_hooks: list[OrderReadyHook] = []
_order_release_hooks: list[OrderReleaseHook] = []
_order_status_hooks: list[OrderStatusHook] = []


def register_order_ready_hook(hook: OrderReadyHook) -> None:
    if hook not in _order_ready_hooks:
        _order_ready_hooks.append(hook)


def register_order_release_hook(hook: OrderReleaseHook) -> None:
    if hook not in _order_release_hooks:
        _order_release_hooks.append(hook)


def register_order_status_hook(hook: OrderStatusHook) -> None:
    if hook not in _order_status_hooks:
        _order_status_hooks.append(hook)


def _compute_total(payload: CreateOrderRequest) -> Decimal:
    raw = sum((item.price * item.qty for item in payload.items), Decimal("0.00"))
    return raw.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def _canonical_request_hash(payload: CreateOrderRequest) -> str:
    normalized = {
        "restaurant_id": payload.restaurant_id,
        "items": [
            {
                "name": item.name,
                "qty": item.qty,
                "price": f"{item.price.quantize(Decimal('0.01'), rounding=ROUND_HALF_UP):.2f}",
            }
            for item in payload.items
        ],
        "drop": {
            "lat": round(payload.drop.lat, 6),
            "lng": round(payload.drop.lng, 6),
        },
    }
    encoded = json.dumps(normalized, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def serialize_order(order: Order) -> OrderResponse:
    return OrderResponse(
        id=order.id,
        status=OrderStatus(order.status),
        total=float(order.total),
        customer_id=order.customer_id,
        restaurant_id=order.restaurant_id,
        rider_id=order.rider_id,
        items=order.items,
        drop=DropLocationInput(lat=order.drop_lat, lng=order.drop_lng),
        paid_at=order.paid_at,
        accepted_at=order.accepted_at,
        ready_at=order.ready_at,
        picked_up_at=order.picked_up_at,
        delivered_at=order.delivered_at,
        cancelled_at=order.cancelled_at,
        created_at=order.created_at,
        updated_at=order.updated_at,
    )


async def create_order(
    db: AsyncSession,
    customer: User,
    payload: CreateOrderRequest,
    idempotency_key: str,
) -> tuple[OrderResponse, bool]:
    """Create an order idempotently per (customer_id, idempotency_key).

    Returns (order_response, created_new).
    """
    req_hash = _canonical_request_hash(payload)
    # Capture scalar ID before any potential rollback expires the ORM object.
    customer_id = customer.id

    # Fast-path check before insert
    existing = (
        await db.execute(
            select(Order).where(
                Order.customer_id == customer_id,
                Order.idempotency_key == idempotency_key,
            )
        )
    ).scalar_one_or_none()
    if existing is not None:
        if existing.request_hash != req_hash:
            raise ConflictError(
                "Idempotency-Key was already used with a different request payload",
                code="IDEMPOTENCY_KEY_REUSED",
            )
        return serialize_order(existing), False

    restaurant = (
        await db.execute(select(Restaurant).where(Restaurant.id == payload.restaurant_id))
    ).scalar_one_or_none()
    if restaurant is None:
        raise NotFoundError("Restaurant not found", code="RESTAURANT_NOT_FOUND")

    total = _compute_total(payload)
    items_json = [
        {
            "name": item.name,
            "qty": item.qty,
            "price": float(item.price.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)),
        }
        for item in payload.items
    ]
    order = Order(
        id=str(uuid4()),
        customer_id=customer_id,
        restaurant_id=restaurant.id,
        items=items_json,
        total=total,
        drop_lat=payload.drop.lat,
        drop_lng=payload.drop.lng,
        status=OrderStatus.PLACED.value,
        idempotency_key=idempotency_key,
        request_hash=req_hash,
    )
    db.add(order)

    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        # Race loser: re-read winning order committed under unique(customer_id, idempotency_key).
        existing = (
            await db.execute(
                select(Order).where(
                    Order.customer_id == customer_id,
                    Order.idempotency_key == idempotency_key,
                )
            )
        ).scalar_one_or_none()
        if existing is None:
            raise
        if existing.request_hash != req_hash:
            raise ConflictError(
                "Idempotency-Key was already used with a different request payload",
                code="IDEMPOTENCY_KEY_REUSED",
            )
        return serialize_order(existing), False

    await db.refresh(order)
    return serialize_order(order), True


async def get_order_for_user(db: AsyncSession, order_id: str, user: User) -> OrderResponse:
    order = (await db.execute(select(Order).where(Order.id == order_id))).scalar_one_or_none()
    if order is None:
        raise NotFoundError("Order not found", code="ORDER_NOT_FOUND")

    allowed = (
        user.role == UserRole.ADMIN.value
        or order.customer_id == user.id
        or order.restaurant_id == user.id
        or (order.rider_id is not None and order.rider_id == user.id)
    )
    if not allowed:
        raise ForbiddenError("You do not have access to this order", code="ORDER_ACCESS_DENIED")

    return serialize_order(order)


async def update_order_status(
    db: AsyncSession,
    redis: Redis,
    order_id: str,
    target_status: OrderStatus,
    actor: User,
) -> OrderResponse:
    # Lock order row first to prevent concurrent illegal transitions and deadlocks.
    order = (
        await db.execute(select(Order).where(Order.id == order_id).with_for_update())
    ).scalar_one_or_none()
    if order is None:
        raise NotFoundError("Order not found", code="ORDER_NOT_FOUND")

    validate_order_transition(
        order=order,
        target_status=target_status,
        actor_id=actor.id,
        actor_role=actor.role,
    )

    db_now = (await db.execute(text("SELECT clock_timestamp()"))).scalar_one()
    order.status = target_status.value
    if target_status == OrderStatus.ACCEPTED:
        order.accepted_at = db_now
    elif target_status == OrderStatus.READY:
        order.ready_at = db_now
    elif target_status == OrderStatus.PICKED_UP:
        order.picked_up_at = db_now
    elif target_status == OrderStatus.DELIVERED:
        order.delivered_at = db_now
    elif target_status == OrderStatus.CANCELLED:
        order.cancelled_at = db_now

    # Release rider capacity inside the same transaction (exact-once) on cancel or delivery.
    if target_status in {OrderStatus.CANCELLED, OrderStatus.DELIVERED}:
        for hook in _order_release_hooks:
            await hook(db, order)

    await db.commit()
    await db.refresh(order)

    # Post-commit side effects: NEVER dispatch inside the HTTP request.
    if target_status == OrderStatus.READY:
        for hook in _order_ready_hooks:
            await hook(redis, order.id)

    for hook in _order_status_hooks:
        await hook(redis, order)

    return serialize_order(order)
