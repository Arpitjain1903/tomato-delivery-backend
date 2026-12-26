import hashlib
import hmac
import time

from app.core.config import settings
from app.core.errors import UnauthorizedError


def sign_webhook_payload(secret: str, timestamp: int, raw_body: bytes) -> str:
    """Compute X-Signature header value: t=<unix>,v1=<hex HMAC-SHA256(secret, '<t>.<raw>')>."""
    signed = f"{timestamp}.".encode("utf-8") + raw_body
    digest = hmac.new(secret.encode("utf-8"), signed, hashlib.sha256).hexdigest()
    return f"t={timestamp},v1={digest}"


def _parse_signature_header(header_value: str | None) -> tuple[int, str]:
    if not header_value:
        raise UnauthorizedError("Missing X-Signature header", code="INVALID_SIGNATURE")

    parts: dict[str, str] = {}
    for item in header_value.split(","):
        if "=" not in item:
            continue
        k, v = item.strip().split("=", 1)
        parts[k.strip()] = v.strip()

    raw_t = parts.get("t")
    raw_v1 = parts.get("v1")
    if not raw_t or not raw_v1:
        raise UnauthorizedError("Malformed X-Signature header", code="INVALID_SIGNATURE")

    try:
        ts = int(raw_t)
    except ValueError as exc:
        raise UnauthorizedError("Invalid signature timestamp", code="INVALID_SIGNATURE") from exc

    return ts, raw_v1.lower()


def verify_webhook_signature(
    raw_body: bytes,
    signature_header: str | None,
    secret: str | None = None,
    tolerance_seconds: int | None = None,
    now: int | None = None,
) -> int:
    """Verify HMAC-SHA256 webhook signature and timestamp window using constant-time compare."""
    webhook_secret = secret if secret is not None else settings.payment_webhook_secret
    tolerance = (
        tolerance_seconds
        if tolerance_seconds is not None
        else settings.payment_webhook_tolerance_seconds
    )
    current = now if now is not None else int(time.time())

    ts, provided_v1 = _parse_signature_header(signature_header)
    if abs(current - ts) > tolerance:
        raise UnauthorizedError(
            "Webhook timestamp outside allowed tolerance window",
            code="WEBHOOK_TIMESTAMP_EXPIRED",
        )

    signed = f"{ts}.".encode("utf-8") + raw_body
    expected_v1 = hmac.new(webhook_secret.encode("utf-8"), signed, hashlib.sha256).hexdigest()

    if not hmac.compare_digest(expected_v1, provided_v1):
        raise UnauthorizedError("Invalid webhook signature", code="INVALID_SIGNATURE")

    return ts
