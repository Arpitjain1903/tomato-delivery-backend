from fastapi import APIRouter, Depends
from pydantic import BaseModel, ConfigDict, Field
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth.models import User
from app.auth.security import get_current_user
from app.core.db import get_db
from app.core.redis import get_redis
from app.support.agent import answer_support_question

router = APIRouter(prefix="/api/support", tags=["support"])


class SupportAskRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    question: str = Field(min_length=1, max_length=1000)
    order_id: str | None = Field(default=None, max_length=36)


class SupportAskResponse(BaseModel):
    answer: str
    order_id: str | None = None
    order_status: str | None = None
    delay_reason: str | None = None
    used_llm: bool
    tool_calls: list[str]


@router.post("/ask", response_model=SupportAskResponse)
async def support_ask(
    payload: SupportAskRequest,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
    redis: Redis = Depends(get_redis),
) -> SupportAskResponse:
    result = await answer_support_question(
        db=db,
        redis=redis,
        user=user,
        question=payload.question,
        order_id=payload.order_id,
    )
    return SupportAskResponse(**result)
