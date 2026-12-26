from datetime import datetime
from decimal import Decimal

from pydantic import BaseModel, ConfigDict, Field

from app.orders.models import OrderStatus


class OrderItemInput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1, max_length=200)
    qty: int = Field(ge=1, le=100)
    price: Decimal = Field(gt=0, max_digits=10, decimal_places=2)


class DropLocationInput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    lat: float = Field(ge=-90.0, le=90.0)
    lng: float = Field(ge=-180.0, le=180.0)


class CreateOrderRequest(BaseModel):
    # Forbid extra fields so clients can never inject total or paid_at.
    model_config = ConfigDict(extra="forbid")

    restaurant_id: str = Field(min_length=1, max_length=36)
    items: list[OrderItemInput] = Field(min_length=1, max_length=100)
    drop: DropLocationInput


class UpdateOrderStatusRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    status: OrderStatus


class OrderResponse(BaseModel):
    id: str
    status: OrderStatus
    total: float
    customer_id: str
    restaurant_id: str
    rider_id: str | None = None
    items: list[dict]
    drop: DropLocationInput
    paid_at: datetime | None = None
    accepted_at: datetime | None = None
    ready_at: datetime | None = None
    picked_up_at: datetime | None = None
    delivered_at: datetime | None = None
    cancelled_at: datetime | None = None
    created_at: datetime
    updated_at: datetime
