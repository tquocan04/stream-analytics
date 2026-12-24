import math
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Self
from uuid import UUID


class EventValidationError(ValueError):
    """Raised event validation error"""


VALID_METHODS = frozenset({"GET", "POST", "PUT", "PATCH", "DELETE"})

@dataclass(slots=True, frozen=True)
class ApiEvent:
    event_id: str
    user_id: str
    region: str
    status_code: int
    endpoint: str
    method: str
    latency_ms: float
    timestamp: str

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> Self:
        if not isinstance(raw, dict):
            raise EventValidationError("record must be a JSON object")
        
        event_id = _validate_uuid_v4(raw)
        user_id = _require_non_empty_str(raw, "user_id")
        region = _require_non_empty_str(raw, "region")
        method = _validate_method(raw)
        endpoint = _validate_endpoint(raw)
        status_code = _validate_status_code(raw)
        latency_ms = _validate_latency_ms(raw)
        timestamp = _validate_utc_timestamp(raw)

        return cls(
            event_id=event_id,
            user_id=user_id,
            region=region,
            status_code=status_code,
            endpoint=endpoint,
            method=method,
            latency_ms=latency_ms,
            timestamp=timestamp,
        )



def _require_non_empty_str(raw: dict[str, Any], key: str) -> str:
    value = raw.get(key)
    
    if value is None:
        raise EventValidationError(f"missing required field: {key}")

    if not isinstance(value, str):
        raise EventValidationError(f"{key} must be a string")

    cleaned = value.strip()
    if not cleaned:
        raise EventValidationError(f"{key} cannot be empty")

    return cleaned


def _validate_uuid_v4(raw: dict[str, Any]) -> str:
    cleaned = _require_non_empty_str(raw, "event_id")

    try:
        parsed = UUID(cleaned)
    except ValueError as exc:
        raise EventValidationError("event_id must be a valid UUID v4") from exc

    if parsed.version != 4 or str(parsed) != cleaned.lower():
        raise EventValidationError("event_id must be a valid UUID v4")

    return str(parsed)


def _validate_method(raw: dict[str, Any]) -> str:
    cleaned = _require_non_empty_str(raw, "method")

    if cleaned not in VALID_METHODS:
        raise EventValidationError("invalid method")

    return cleaned


def _validate_endpoint(raw: dict[str, Any]) -> str:
    cleaned = _require_non_empty_str(raw, "endpoint")

    if not cleaned.startswith("/"):
        raise EventValidationError("endpoint must start with '/'")

    return cleaned


def _validate_status_code(raw: dict[str, Any]) -> int:
    value = raw.get("status_code")

    if value is None:
        raise EventValidationError("missing required field: status_code")

    if isinstance(value, bool) or not isinstance(value, int):
        raise EventValidationError("status_code must be an integer")

    if not (100 <= value <= 599):
        raise EventValidationError("status_code must be in range [100..599]")

    return value


def _validate_latency_ms(raw: dict[str, Any]) -> float:
    value = raw.get("latency_ms")

    if value is None:
        raise EventValidationError("missing required field: latency_ms")

    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise EventValidationError("latency_ms must be a number")

    if not math.isfinite(value):
        raise EventValidationError("latency_ms must be finite")
    
    if value < 0.0:
        raise EventValidationError("latency_ms must be >= 0.0")

    return float(value)


def _validate_utc_timestamp(raw: dict[str, Any]) -> str:
    cleaned = _require_non_empty_str(raw, "timestamp")

    if "T" not in cleaned:
        raise EventValidationError("timestamp must be a valid ISO-8601 UTC string")

    try:
        dt = datetime.fromisoformat(cleaned)
    except ValueError as exc:
        raise EventValidationError("timestamp must be a valid ISO-8601 UTC string") from exc
    
    if dt.tzinfo is None or dt.utcoffset() != timedelta(0):
        raise EventValidationError("timestamp must be in UTC (Z or +00:00)")
    
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")