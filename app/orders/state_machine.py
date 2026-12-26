from app.auth.models import UserRole
from app.core.errors import ConflictError, ForbiddenError
from app.orders.models import Order, OrderStatus

# Allowed non-cancel state progression
LINEAR_TRANSITIONS: dict[OrderStatus, tuple[OrderStatus, str]] = {
    OrderStatus.PLACED: (OrderStatus.ACCEPTED, UserRole.RESTAURANT.value),
    OrderStatus.ACCEPTED: (OrderStatus.READY, UserRole.RESTAURANT.value),
    OrderStatus.READY: (OrderStatus.PICKED_UP, UserRole.RIDER.value),
    OrderStatus.PICKED_UP: (OrderStatus.DELIVERED, UserRole.RIDER.value),
}

# States from which each role is allowed to cancel
CANCELLABLE_STATES_BY_ROLE: dict[str, set[OrderStatus]] = {
    UserRole.CUSTOMER.value: {OrderStatus.PLACED, OrderStatus.ACCEPTED},
    UserRole.RESTAURANT.value: {OrderStatus.PLACED, OrderStatus.ACCEPTED, OrderStatus.READY},
    UserRole.ADMIN.value: {
        OrderStatus.PLACED,
        OrderStatus.ACCEPTED,
        OrderStatus.READY,
        OrderStatus.PICKED_UP,
    },
}


def validate_order_transition(
    order: Order,
    target_status: OrderStatus,
    actor_id: str,
    actor_role: str,
) -> None:
    """Validate legal order state transition, actor role, ownership, and payment guard.

    Raises ForbiddenError (403) for cross-actor ownership mismatches and
    ConflictError (409) for illegal transitions, wrong role for a state, or unpaid accept.
    """
    current = OrderStatus(order.status)

    if current in {OrderStatus.DELIVERED, OrderStatus.CANCELLED}:
        raise ConflictError(
            f"Cannot transition order from terminal state {current.value} to {target_status.value}",
            code="ILLEGAL_TRANSITION",
        )

    if target_status == OrderStatus.CANCELLED:
        if actor_role == UserRole.CUSTOMER.value and order.customer_id != actor_id:
            raise ForbiddenError("You can only cancel your own orders", code="NOT_ORDER_CUSTOMER")
        if actor_role == UserRole.RESTAURANT.value and order.restaurant_id != actor_id:
            raise ForbiddenError("You can only cancel your restaurant's orders", code="NOT_ORDER_RESTAURANT")

        allowed_from = CANCELLABLE_STATES_BY_ROLE.get(actor_role, set())
        if current not in allowed_from:
            raise ConflictError(
                f"Role '{actor_role}' cannot cancel an order in state {current.value}",
                code="ILLEGAL_CANCELLATION",
            )
        return

    expected = LINEAR_TRANSITIONS.get(current)
    if expected is None or expected[0] != target_status:
        raise ConflictError(
            f"Illegal order transition: {current.value} -> {target_status.value}",
            code="ILLEGAL_TRANSITION",
        )

    required_role = expected[1]
    if actor_role != required_role:
        raise ConflictError(
            f"Only '{required_role}' may transition order from {current.value} to {target_status.value}",
            code="ILLEGAL_TRANSITION_ROLE",
        )

    if required_role == UserRole.RESTAURANT.value:
        if order.restaurant_id != actor_id:
            raise ForbiddenError("You do not own this order's restaurant", code="NOT_ORDER_RESTAURANT")
        if target_status == OrderStatus.ACCEPTED and order.paid_at is None:
            raise ConflictError(
                "Order cannot be accepted before payment succeeds",
                code="ORDER_NOT_PAID",
            )

    if required_role == UserRole.RIDER.value:
        if order.rider_id is None or order.rider_id != actor_id:
            raise ConflictError(
                "Only the assigned rider may update this order",
                code="RIDER_NOT_ASSIGNED",
            )
