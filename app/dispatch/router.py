from fastapi import APIRouter, Depends
from pydantic import BaseModel
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth.models import UserRole
from app.auth.security import AuthActor, require_actor_roles
from app.core.db import get_db
from app.core.errors import ForbiddenError
from app.core.redis import get_redis
from app.dispatch.service import accept_offer, list_live_offers_for_rider

router = APIRouter(prefix="/api/riders", tags=["dispatch"])


class RiderOfferItem(BaseModel):
    offer_id: str
    order_id: str


class RiderOffersResponse(BaseModel):
    offers: list[RiderOfferItem]


class AcceptOfferResponse(BaseModel):
    offer_id: str
    order_id: str
    status: str


@router.get("/{rider_id}/offers", response_model=RiderOffersResponse)
async def get_rider_offers(
    rider_id: str,
    user: AuthActor = Depends(require_actor_roles(UserRole.RIDER, UserRole.ADMIN)),
    db: AsyncSession = Depends(get_db),
) -> RiderOffersResponse:
    if user.role == UserRole.RIDER.value and user.id != rider_id:
        raise ForbiddenError("You can only view your own offers", code="NOT_OWN_RIDER")

    offers = await list_live_offers_for_rider(db=db, rider_id=rider_id)
    return RiderOffersResponse(offers=[RiderOfferItem(**item) for item in offers])


@router.post("/{rider_id}/offers/{offer_id}/accept", response_model=AcceptOfferResponse)
async def post_accept_offer(
    rider_id: str,
    offer_id: str,
    rider: AuthActor = Depends(require_actor_roles(UserRole.RIDER)),
    db: AsyncSession = Depends(get_db),
    redis: Redis = Depends(get_redis),
) -> AcceptOfferResponse:
    if rider.id != rider_id:
        raise ForbiddenError("You can only accept offers sent to you", code="NOT_OWN_RIDER")

    result = await accept_offer(db=db, rider_id=rider_id, offer_id=offer_id, redis=redis)
    return AcceptOfferResponse(**result)
