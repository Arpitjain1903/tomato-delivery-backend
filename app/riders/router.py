from fastapi import APIRouter, Depends
from redis.asyncio import Redis

from app.auth.models import UserRole
from app.auth.security import AuthActor, require_actor_roles
from app.core.errors import ForbiddenError
from app.core.redis import get_redis
from app.riders.location import update_rider_location
from app.riders.schemas import RiderLocationResponse, RiderLocationUpdate

router = APIRouter(prefix="/api/riders", tags=["riders"])


@router.post("/{rider_id}/location", response_model=RiderLocationResponse)
async def post_rider_location(
    rider_id: str,
    payload: RiderLocationUpdate,
    rider: AuthActor = Depends(require_actor_roles(UserRole.RIDER)),
    redis: Redis = Depends(get_redis),
) -> RiderLocationResponse:
    if rider.id != rider_id:
        raise ForbiddenError(
            "You can only update your own rider location",
            code="NOT_OWN_RIDER",
        )

    ts = await update_rider_location(
        redis=redis,
        rider_id=rider_id,
        lat=payload.lat,
        lng=payload.lng,
    )
    return RiderLocationResponse(
        rider_id=rider_id,
        lat=payload.lat,
        lng=payload.lng,
        updated_at=ts,
    )
