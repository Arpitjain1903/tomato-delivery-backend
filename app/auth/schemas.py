from typing import Literal

from pydantic import BaseModel, Field

from app.auth.models import UserRole


class LocationInput(BaseModel):
    lat: float = Field(ge=-90.0, le=90.0)
    lng: float = Field(ge=-180.0, le=180.0)


class RegisterRequest(BaseModel):
    email: str = Field(min_length=3, max_length=255)
    password: str = Field(min_length=6, max_length=128)
    role: str = Field(description="customer, restaurant, or rider (admin forbidden)")
    full_name: str = Field(default="", max_length=255)
    # Optional restaurant fields (required when role == restaurant)
    restaurant_name: str | None = Field(default=None, max_length=255)
    location: LocationInput | None = None
    # Optional rider fields
    capacity: int = Field(default=2, ge=1, le=20)


class LoginRequest(BaseModel):
    email: str = Field(min_length=3, max_length=255)
    password: str = Field(min_length=1, max_length=128)


class UserResponse(BaseModel):
    id: str
    email: str
    role: UserRole
    full_name: str
    capacity: int | None = None
    load: int | None = None
    location: LocationInput | None = None


class TokenResponse(BaseModel):
    access_token: str
    token_type: Literal["bearer"] = "bearer"
    user: UserResponse
