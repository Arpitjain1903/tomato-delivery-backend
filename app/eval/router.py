import asyncio
import random
from uuid import uuid4

from fastapi import APIRouter, Depends
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth.models import Restaurant, Rider, User, UserRole
from app.auth.security import create_access_token, hash_password
from app.core.config import settings
from app.core.db import get_db
from app.core.errors import NotFoundError

router = APIRouter(prefix="/api/eval", tags=["eval"])


class NearPoint(BaseModel):
    lat: float = Field(ge=-90.0, le=90.0)
    lng: float = Field(ge=-180.0, le=180.0)


class EvalActorsRequest(BaseModel):
    riders: int = Field(default=0, ge=0, le=500)
    restaurants: int = Field(default=0, ge=0, le=200)
    customers: int = Field(default=0, ge=0, le=500)
    near: NearPoint
    rider_capacity: int = Field(default=2, ge=1, le=20)


class EvalRiderOut(BaseModel):
    id: str
    token: str
    capacity: int


class EvalSimpleActorOut(BaseModel):
    id: str
    token: str


class EvalActorsResponse(BaseModel):
    riders: list[EvalRiderOut]
    restaurants: list[EvalSimpleActorOut]
    customers: list[EvalSimpleActorOut]


def _jitter(coord: float, max_delta: float = 0.005) -> float:
    return round(coord + random.uniform(-max_delta, max_delta), 6)


def _clamp_lat(lat: float) -> float:
    return max(-90.0, min(90.0, lat))


def _clamp_lng(lng: float) -> float:
    return max(-180.0, min(180.0, lng))


@router.post("/actors", response_model=EvalActorsResponse)
async def create_eval_actors(
    payload: EvalActorsRequest,
    db: AsyncSession = Depends(get_db),
) -> EvalActorsResponse:
    if not settings.eval_enabled:
        raise NotFoundError("Eval endpoint is disabled", code="NOT_FOUND")

    batch = uuid4().hex[:8]
    # Pre-hash one password per batch off the event loop so creating 100+ actors stays fast.
    default_pw_hash = await asyncio.to_thread(hash_password, f"eval-{batch}")

    riders_out: list[EvalRiderOut] = []
    restaurants_out: list[EvalSimpleActorOut] = []
    customers_out: list[EvalSimpleActorOut] = []
    rider_rows: list[Rider] = []
    restaurant_rows: list[Restaurant] = []

    for i in range(payload.riders):
        rid = str(uuid4())
        db.add(
            User(
                id=rid,
                email=f"rider-{batch}-{i}@eval.tomato.local",
                password_hash=default_pw_hash,
                role=UserRole.RIDER.value,
                full_name=f"Eval Rider {i}",
            )
        )
        rider_rows.append(
            Rider(
                id=rid,
                name=f"Eval Rider {i}",
                capacity=payload.rider_capacity,
                load=0,
            )
        )
        token = create_access_token(user_id=rid, role=UserRole.RIDER.value)
        riders_out.append(EvalRiderOut(id=rid, token=token, capacity=payload.rider_capacity))

    for i in range(payload.restaurants):
        rest_id = str(uuid4())
        db.add(
            User(
                id=rest_id,
                email=f"restaurant-{batch}-{i}@eval.tomato.local",
                password_hash=default_pw_hash,
                role=UserRole.RESTAURANT.value,
                full_name=f"Eval Restaurant {i}",
            )
        )
        restaurant_rows.append(
            Restaurant(
                id=rest_id,
                name=f"Eval Restaurant {i}",
                lat=_clamp_lat(_jitter(payload.near.lat)),
                lng=_clamp_lng(_jitter(payload.near.lng)),
            )
        )
        token = create_access_token(user_id=rest_id, role=UserRole.RESTAURANT.value)
        restaurants_out.append(EvalSimpleActorOut(id=rest_id, token=token))

    for i in range(payload.customers):
        cid = str(uuid4())
        db.add(
            User(
                id=cid,
                email=f"customer-{batch}-{i}@eval.tomato.local",
                password_hash=default_pw_hash,
                role=UserRole.CUSTOMER.value,
                full_name=f"Eval Customer {i}",
            )
        )
        token = create_access_token(user_id=cid, role=UserRole.CUSTOMER.value)
        customers_out.append(EvalSimpleActorOut(id=cid, token=token))

    # Flush parent User rows before child Rider/Restaurant rows satisfy the FK.
    await db.flush()
    db.add_all(rider_rows)
    db.add_all(restaurant_rows)
    await db.commit()

    return EvalActorsResponse(
        riders=riders_out,
        restaurants=restaurants_out,
        customers=customers_out,
    )
