from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Any, Optional, Union

from pydantic import BaseModel, Field, field_validator


INT32_MIN = -(2**31)
INT32_MAX = 2**31 - 1
INT64_MIN = -(2**63)
INT64_MAX = 2**63 - 1


class EventType(str, Enum):
    VIEW_STARTED = "VIEW_STARTED"
    VIEW_FINISHED = "VIEW_FINISHED"
    VIEW_PAUSED = "VIEW_PAUSED"
    VIEW_RESUMED = "VIEW_RESUMED"
    LIKED = "LIKED"
    SEARCHED = "SEARCHED"


class DeviceType(str, Enum):
    MOBILE = "MOBILE"
    DESKTOP = "DESKTOP"
    TV = "TV"
    TABLET = "TABLET"


class MovieEventIn(BaseModel):
    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    user_id: str = Field(..., min_length=1, max_length=128)
    movie_id: str = Field(..., min_length=1, max_length=128)
    event_type: EventType
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    device_type: DeviceType
    session_id: str = Field(..., min_length=1, max_length=128)
    progress_seconds: int = Field(default=0, ge=0, le=INT32_MAX)

    @field_validator("event_id")
    @classmethod
    def validate_event_id_uuid(cls, value: str) -> str:
        try:
            parsed = uuid.UUID(str(value))
        except (ValueError, TypeError) as exc:
            raise ValueError("event_id must be a valid UUID string") from exc
        return str(parsed)

    @field_validator("user_id", "movie_id", "session_id")
    @classmethod
    def validate_non_blank_strings(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("field must not be empty or whitespace")
        return cleaned

    @field_validator("timestamp", mode="before")
    @classmethod
    def parse_timestamp(cls, value: Union[str, int, float, datetime]) -> datetime:
        if isinstance(value, datetime):
            if value.tzinfo is None:
                return value.replace(tzinfo=timezone.utc)
            return value.astimezone(timezone.utc)
        if isinstance(value, (int, float)):
            # Accept epoch milliseconds (standard Avro timestamp-millis) or epoch seconds
            epoch_val = float(value)
            if epoch_val > 1e11:
                return datetime.fromtimestamp(epoch_val / 1000.0, tz=timezone.utc)
            return datetime.fromtimestamp(epoch_val, tz=timezone.utc)
        if isinstance(value, str):
            normalized = value.strip()
            if normalized.endswith("Z"):
                normalized = normalized[:-1] + "+00:00"
            dt = datetime.fromisoformat(normalized)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.astimezone(timezone.utc)
        raise ValueError("timestamp must be an ISO-8601 string, datetime, or epoch ms")

    def timestamp_ms(self) -> int:
        return int(round(self.timestamp.timestamp() * 1000))

    def timestamp_iso(self) -> str:
        return self.timestamp.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")

    def to_avro_record(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "user_id": self.user_id,
            "movie_id": self.movie_id,
            "event_type": self.event_type.value,
            "timestamp": self.timestamp_ms(),
            "device_type": self.device_type.value,
            "session_id": self.session_id,
            "progress_seconds": int(self.progress_seconds),
        }


class EventPublishResponse(BaseModel):
    event_id: str
    status: str = "published"
    topic: str
    partition_key: str
    timestamp: str


class SeedRequest(BaseModel):
    days: int = Field(default=14, ge=1, le=90)
    users_per_day: int = Field(default=30, ge=5, le=500)
    seed: Optional[int] = Field(default=42)


class LiveGeneratorStartRequest(BaseModel):
    events_per_second: float = Field(default=2.0, gt=0.0, le=50.0)


class AvroValidationError(ValueError):
    """Raised when an event record violates the Avro schema contract."""


def load_avro_schema(schema_path: Union[str, Path]) -> dict[str, Any]:
    path = Path(schema_path)
    with path.open("r", encoding="utf-8") as handle:
        return json.load(handle)


def validate_record_against_avsc(
    record: dict[str, Any], schema: dict[str, Any]
) -> None:
    """Validate a Python dict against the MovieEvent Avro schema.

    Uses fastavro.validate when available and enforces strict pure-Python
    structural checks regardless of environment.
    """
    if schema.get("type") != "record":
        raise AvroValidationError("Avro root schema must be of type 'record'")

    fields = schema.get("fields", [])
    expected_names = {f["name"] for f in fields}
    missing = expected_names - set(record.keys())
    if missing:
        raise AvroValidationError(f"Missing required Avro fields: {sorted(missing)}")

    extra = set(record.keys()) - expected_names
    if extra:
        raise AvroValidationError(f"Unexpected Avro fields: {sorted(extra)}")

    for field in fields:
        name = field["name"]
        field_type = field["type"]
        val = record[name]

        if field_type == "string":
            if not isinstance(val, str):
                raise AvroValidationError(f"Field '{name}' must be string")
        elif field_type == "int":
            if isinstance(val, bool) or not isinstance(val, int):
                raise AvroValidationError(f"Field '{name}' must be int")
            if not (INT32_MIN <= val <= INT32_MAX):
                raise AvroValidationError(f"Field '{name}' out of int32 range")
        elif field_type == "long":
            if isinstance(val, bool) or not isinstance(val, int):
                raise AvroValidationError(f"Field '{name}' must be long")
            if not (INT64_MIN <= val <= INT64_MAX):
                raise AvroValidationError(f"Field '{name}' out of int64 range")
        elif isinstance(field_type, dict):
            sub_type = field_type.get("type")
            if sub_type == "enum":
                symbols = field_type.get("symbols", [])
                if not isinstance(val, str) or val not in symbols:
                    raise AvroValidationError(
                        f"Field '{name}' value {val!r} not in enum symbols {symbols}"
                    )
            elif sub_type == "long":
                if isinstance(val, bool) or not isinstance(val, int):
                    raise AvroValidationError(
                        f"Field '{name}' must be int/long for logicalType "
                        f"{field_type.get('logicalType')}"
                    )
                if not (INT64_MIN <= val <= INT64_MAX):
                    raise AvroValidationError(f"Field '{name}' out of int64 range")
            else:
                raise AvroValidationError(
                    f"Unsupported Avro complex type for field '{name}': {sub_type}"
                )
        else:
            raise AvroValidationError(
                f"Unsupported Avro type for field '{name}': {field_type}"
            )

    try:
        import fastavro  # type: ignore

        parsed = fastavro.parse_schema(schema)
        if not fastavro.validate(record, parsed, raise_errors=False):
            raise AvroValidationError("Record failed fastavro schema validation")
    except ImportError:
        pass
