from functools import lru_cache
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application configuration loaded from environment variables and .env."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    # App
    app_name: str = "Tomato"
    app_version: str = "0.1.0"
    app_env: str = "development"
    debug: bool = False
    cors_origins: str = "*"

    # Database & Redis
    database_url: str = "postgresql+asyncpg://tomato:tomato@localhost:5432/tomato"
    redis_url: str = "redis://localhost:6379/0"

    # Auth / JWT
    jwt_secret: str = "change-me-in-production-use-a-long-random-secret"
    jwt_algorithm: str = "HS256"
    jwt_expire_minutes: int = 1440

    # Eval hook (must be explicitly enabled on test deployments)
    eval_enabled: bool = False

    # Payments
    payment_webhook_secret: str = "whsec_aiopen_r2_test"
    payment_webhook_tolerance_seconds: int = 300  # 5 minutes

    # Riders & Dispatch
    rider_offline_after_seconds: int = 60
    dispatch_radius_km: float = 5.0
    dispatch_offer_ttl_seconds: int = 30
    dispatch_sweeper_interval_seconds: float = 1.0
    dispatch_stuck_ready_seconds: int = 10

    # Tracking / ETA
    avg_speed_kmh: float = 25.0

    # AI Support
    llm_model: str = "gemini-2.0-flash"
    llm_api_key: str = Field(default="")

    @property
    def cors_origin_list(self) -> list[str]:
        origins = [item.strip() for item in self.cors_origins.split(",") if item.strip()]
        return origins or ["*"]


@lru_cache
def get_settings() -> Settings:
    return Settings()


settings = get_settings()
