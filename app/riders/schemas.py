from pydantic import BaseModel, ConfigDict, Field


class RiderLocationUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    lat: float = Field(ge=-90.0, le=90.0)
    lng: float = Field(ge=-180.0, le=180.0)


class RiderLocationResponse(BaseModel):
    rider_id: str
    lat: float
    lng: float
    updated_at: float
