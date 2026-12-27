import asyncio
from uuid import uuid4

from fastapi import APIRouter, Depends, status
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth.models import Restaurant, Rider, User, UserRole
from app.auth.schemas import (
    LocationInput,
    LoginRequest,
    RegisterRequest,
    TokenResponse,
    UserResponse,
)
from app.auth.security import (
    create_access_token,
    get_current_user,
    hash_password,
    verify_password,
)
from app.core.db import get_db
from app.core.errors import BadRequestError, ConflictError, ForbiddenError, UnauthorizedError

router = APIRouter(prefix="/api/auth", tags=["auth"])

PUBLIC_ROLES = {UserRole.CUSTOMER.value, UserRole.RESTAURANT.value, UserRole.RIDER.value}


async def _build_user_response(db: AsyncSession, user: User) -> UserResponse:
    capacity: int | None = None
    load: int | None = None
    location: LocationInput | None = None

    if user.role == UserRole.RIDER.value:
        rider = (await db.execute(select(Rider).where(Rider.id == user.id))).scalar_one_or_none()
        if rider is not None:
            capacity = rider.capacity
            load = rider.load
    elif user.role == UserRole.RESTAURANT.value:
        restaurant = (
            await db.execute(select(Restaurant).where(Restaurant.id == user.id))
        ).scalar_one_or_none()
        if restaurant is not None:
            location = LocationInput(lat=restaurant.lat, lng=restaurant.lng)

    return UserResponse(
        id=user.id,
        email=user.email,
        role=UserRole(user.role),
        full_name=user.full_name,
        capacity=capacity,
        load=load,
        location=location,
    )


@router.post("/register", response_model=TokenResponse, status_code=status.HTTP_201_CREATED)
async def register(payload: RegisterRequest, db: AsyncSession = Depends(get_db)) -> TokenResponse:
    role = payload.role.strip().lower()
    if role == UserRole.ADMIN.value:
        raise ForbiddenError("Public registration cannot create admin accounts", code="ADMIN_FORBIDDEN")
    if role not in PUBLIC_ROLES:
        raise BadRequestError(
            "Role must be one of: customer, restaurant, rider",
            code="INVALID_ROLE",
        )

    email = payload.email.strip().lower()
    if "@" not in email:
        raise BadRequestError("A valid email address is required", code="INVALID_EMAIL")

    if role == UserRole.RESTAURANT.value and payload.location is None:
        raise BadRequestError(
            "Restaurant registration requires location {lat, lng}",
            code="LOCATION_REQUIRED",
        )

    pw_hash = await asyncio.to_thread(hash_password, payload.password)
    user_id = str(uuid4())
    user = User(
        id=user_id,
        email=email,
        password_hash=pw_hash,
        role=role,
        full_name=payload.full_name.strip() or email.split("@")[0],
    )
    db.add(user)
    try:
        # Flush User first so FK children (Restaurant/Rider) always satisfy users.id FK.
        await db.flush()
    except IntegrityError as exc:
        await db.rollback()
        raise ConflictError("An account with this email already exists", code="EMAIL_EXISTS") from exc

    if role == UserRole.RESTAURANT.value and payload.location is not None:
        db.add(
            Restaurant(
                id=user_id,
                name=(payload.restaurant_name or payload.full_name or email.split("@")[0]).strip(),
                lat=payload.location.lat,
                lng=payload.location.lng,
            )
        )
    elif role == UserRole.RIDER.value:
        db.add(
            Rider(
                id=user_id,
                name=(payload.full_name or email.split("@")[0]).strip(),
                capacity=payload.capacity,
                load=0,
            )
        )

    await db.commit()

    token = create_access_token(user_id=user.id, role=user.role)
    return TokenResponse(access_token=token, user=await _build_user_response(db, user))


@router.post("/login", response_model=TokenResponse)
async def login(payload: LoginRequest, db: AsyncSession = Depends(get_db)) -> TokenResponse:
    email = payload.email.strip().lower()
    user = (await db.execute(select(User).where(User.email == email))).scalar_one_or_none()
    if user is None or not await asyncio.to_thread(verify_password, payload.password, user.password_hash):
        raise UnauthorizedError("Invalid email or password", code="INVALID_CREDENTIALS")

    token = create_access_token(user_id=user.id, role=user.role)
    return TokenResponse(access_token=token, user=await _build_user_response(db, user))


@router.get("/me", response_model=UserResponse)
async def me(
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> UserResponse:
    return await _build_user_response(db, user)
