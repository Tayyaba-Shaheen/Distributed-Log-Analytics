
"""Event model for the simulated online-shopping platform."""

from __future__ import annotations

import itertools
import json
import random
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any


EVENT_TYPES = (
    "user_login",
    "product_search",
    "payment_success",
    "payment_failed",
    "application_error",
    "user_registration",
    "order_creation",
)

VALID_STATUSES = ("success", "failure", "error")

REQUIRED_STRING_FIELDS = (
    "event_id",
    "event_type",
    "user_id",
    "service",
    "status",
    "timestamp",
)

_EVENT_WEIGHTS = {
    "user_login": 25,
    "product_search": 35,
    "payment_success": 12,
    "payment_failed": 3,
    "application_error": 4,
    "user_registration": 5,
    "order_creation": 16,
}

INVALID_KINDS = (
    "malformed_json",
    "missing_field",
    "unknown_event_type",
    "bad_timestamp",
)

_SERVICES = (
    "web-frontend",
    "auth-service",
    "search-service",
    "payment-service",
    "order-service",
)

_PRODUCTS = (
    "laptop", "phone", "headphones", "keyboard", "mouse",
    "monitor", "backpack", "shoes", "watch", "camera",
)

_DEVICES = ("android", "ios", "windows", "macos", "linux")
_SIGNUP_SOURCES = ("organic", "referral", "advertisement", "social_media")
_PAYMENT_METHODS = ("credit_card", "debit_card", "wallet", "bank_transfer")

_FAILURE_REASONS = (
    "insufficient_funds",
    "card_declined",
    "gateway_timeout",
    "fraud_suspected",
)

_ERROR_MESSAGES = {
    "DB_TIMEOUT": "Database query timed out",
    "HTTP_500": "Internal server error",
    "UPSTREAM_UNAVAILABLE": "Dependent service unavailable",
    "CACHE_FAILURE": "Cache lookup failed",
}

_ERROR_CODES = tuple(_ERROR_MESSAGES)


class EventValidationError(ValueError):
    """Raised when an event is invalid."""


@dataclass(frozen=True)
class GeneratedMessage:
    """Message prepared for the Kafka producer."""

    key: bytes | None
    value: bytes
    invalid_kind: str | None


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def serialize_event(event: dict[str, Any]) -> bytes:
    return json.dumps(event, separators=(",", ":")).encode("utf-8")


def validate_event(data: dict[str, Any]) -> dict[str, Any]:
    """Validate an event and return it."""

    for name in REQUIRED_STRING_FIELDS:
        value = data.get(name)

        if not isinstance(value, str) or not value.strip():
            raise EventValidationError(
                f"field {name!r} is missing or not a non-empty string"
            )

    if data["event_type"] not in EVENT_TYPES:
        raise EventValidationError(
            f"unknown event_type {data['event_type']!r}"
        )

    if data["status"] not in VALID_STATUSES:
        raise EventValidationError(
            f"invalid status {data['status']!r}"
        )

    try:
        uuid.UUID(data["event_id"])
    except ValueError:
        raise EventValidationError(
            "event_id is not a valid UUID"
        ) from None

    try:
        parsed = datetime.fromisoformat(data["timestamp"])
    except ValueError:
        raise EventValidationError(
            "timestamp is not ISO-8601"
        ) from None

    if parsed.tzinfo is None:
        raise EventValidationError(
            "timestamp must include a timezone"
        )

    if "details" in data and not isinstance(data["details"], dict):
        raise EventValidationError("details must be a JSON object")

    return data


def parse_event(raw: bytes | str) -> dict[str, Any]:
    """Decode JSON and validate the event."""

    try:
        data = json.loads(raw)
    except (ValueError, UnicodeError) as exc:
        raise EventValidationError(f"not valid JSON: {exc}") from None

    if not isinstance(data, dict):
        raise EventValidationError("event must be a JSON object")

    return validate_event(data)


class EventFactory:
    """Creates realistic shopping-platform events."""

    def __init__(
        self,
        seed: int | None = None,
        invalid_ratio: float = 0.0,
        user_pool_size: int = 5000,
    ):
        if not 0.0 <= invalid_ratio <= 1.0:
            raise ValueError("invalid_ratio must be between 0 and 1")

        if user_pool_size <= 0:
            raise ValueError("user_pool_size must be positive")

        self._rng = random.Random(seed)
        self._invalid_ratio = invalid_ratio
        self._user_pool_size = user_pool_size

        self._cum_weights = list(
            itertools.accumulate(
                _EVENT_WEIGHTS[event_type]
                for event_type in EVENT_TYPES
            )
        )

    def create_event(self) -> dict[str, Any]:
        rng = self._rng

        event_type = rng.choices(
            EVENT_TYPES,
            cum_weights=self._cum_weights,
            k=1,
        )[0]

        service, status, details = self._build_details(event_type)

        return {
            "event_id": str(uuid.uuid4()),
            "event_type": event_type,
            "user_id": f"user-{rng.randint(1, self._user_pool_size)}",
            "service": service,
            "status": status,
            "timestamp": utc_now_iso(),
            "details": details,
        }

    def next_message(self) -> GeneratedMessage:
        """Generate a valid or deliberately corrupted message."""

        event = self.create_event()
        key = event["user_id"].encode("utf-8")

        if (
            self._invalid_ratio > 0
            and self._rng.random() < self._invalid_ratio
        ):
            return self._corrupt(event, key)

        return GeneratedMessage(
            key=key,
            value=serialize_event(event),
            invalid_kind=None,
        )

    def _build_details(
        self,
        event_type: str,
    ) -> tuple[str, str, dict[str, Any]]:

        rng = self._rng

        if event_type == "user_login":
            ip = (
                f"10.{rng.randint(0, 255)}."
                f"{rng.randint(0, 255)}.{rng.randint(1, 254)}"
            )

            return "auth-service", "success", {
                "ip_address": ip,
                "device": rng.choice(_DEVICES),
            }

        if event_type == "user_registration":
            return "auth-service", "success", {
                "signup_source": rng.choice(_SIGNUP_SOURCES)
            }

        if event_type == "product_search":
            return "search-service", "success", {
                "query": rng.choice(_PRODUCTS),
                "results_count": rng.randint(0, 200),
            }

        if event_type == "payment_success":
            return "payment-service", "success", {
                "amount": round(rng.uniform(5, 500), 2),
                "currency": "USD",
                "payment_method": rng.choice(_PAYMENT_METHODS),
            }

        if event_type == "payment_failed":
            return "payment-service", "failure", {
                "amount": round(rng.uniform(5, 500), 2),
                "currency": "USD",
                "reason": rng.choice(_FAILURE_REASONS),
            }

        if event_type == "application_error":
            code = rng.choice(_ERROR_CODES)

            return rng.choice(_SERVICES), "error", {
                "error_code": code,
                "message": _ERROR_MESSAGES[code],
            }

        return "order-service", "success", {
            "order_id": f"ORD-{rng.randint(100000, 999999)}",
            "items": rng.randint(1, 8),
            "total": round(rng.uniform(10, 900), 2),
        }

    def _corrupt(
        self,
        event: dict[str, Any],
        key: bytes,
    ) -> GeneratedMessage:

        kind = self._rng.choice(INVALID_KINDS)

        if kind == "malformed_json":
            text = serialize_event(event).decode("utf-8")

            return GeneratedMessage(
                key=None,
                value=text[:len(text) // 2].encode("utf-8"),
                invalid_kind=kind,
            )

        broken = dict(event)

        if kind == "missing_field":
            del broken["user_id"]

        elif kind == "unknown_event_type":
            broken["event_type"] = "teleport_user"

        else:
            broken["timestamp"] = "not-a-timestamp"

        return GeneratedMessage(
            key=key,
            value=serialize_event(broken),
            invalid_kind=kind,
        )
