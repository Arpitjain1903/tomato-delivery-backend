from functools import lru_cache
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


def normalize_async_database_url(url: str) -> str:
    """Normalize hosted Postgres URLs (Render, Neon, Supabase) for SQLAlchemy asyncpg.

    - Converts postgres:// or postgresql:// to postgresql+asyncpg://
    - Maps sslmode=... to ssl=... (asyncpg rejects sslmode query param)
    - Drops libpq-only parameters like channel_binding that asyncpg does not accept
    """
    if not url:
        return url

    if url.startswith("postgres://"):
        url = "postgresql+asyncpg://" + url[len("postgres://") :]
    elif url.startswith("postgresql://"):
        url = "postgresql+asyncpg://" + url[len("postgresql://") :]

    parts = urlsplit(url)
    if not parts.query:
        return url

    params: list[tuple[str, str]] = []
    for key, value in parse_qsl(parts.query, keep_blank_values=True):
        if key == "sslmode":
            params.append(("ssl", value))
        elif key == "channel_binding":
            continue
        else:
            params.append((key, value))

    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(params), parts.fragment))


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

    # Database & Redis (hosted URLs from .env locally or Render env vars in prod)
    database_url: str = "postgresql+asyncpg://tomato:tomato@localhost:5432/tomato"
    redis_url: str = "redis://localhost:6379/0"
    db_pool_size: int = 10
    db_max_overflow: int = 20

    # Separate database/redis strictly for automated tests (never production)
    test_database_url: str = ""
    test_redis_url: str = ""

    # In-process background dispatch worker & sweeper (started in FastAPI lifespan)
    run_worker: bool = True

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
    dispatch_worker_concurrency: int = 4
    dispatch_sweeper_batch_size: int = 100
    dispatch_retry_cooldown_seconds: int = 10

    # Tracking / ETA
    avg_speed_kmh: float = 25.0

    # AI Support
    llm_model: str = "gemini-2.5-flash-lite"
    llm_api_key: str = Field(default="")

    # Bonus: Redis-backed rate limiting (exempts health, docs, eval, webhooks)
    rate_limit_enabled: bool = True
    rate_limit_per_user_per_min: int = 600
    rate_limit_support_per_min: int = 30
    rate_limit_auth_per_min: int = 60

    @property
    def async_database_url(self) -> str:
        return normalize_async_database_url(self.database_url)

    @property
    def async_test_database_url(self) -> str:
        return normalize_async_database_url(self.test_database_url)

    @property
    def cors_origin_list(self) -> list[str]:
        origins = [item.strip() for item in self.cors_origins.split(",") if item.strip()]
        return origins or ["*"]


@lru_cache
def get_settings() -> Settings:
    return Settings()


settings = get_settings()
