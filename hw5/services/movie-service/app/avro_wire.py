from __future__ import annotations

import io
import json
import logging
import struct
from dataclasses import dataclass
from typing import Any, Callable, Optional

import requests

from .models import validate_record_against_avsc

logger = logging.getLogger(__name__)

CONFLUENT_MAGIC_BYTE = 0
WIRE_HEADER_FORMAT = ">bI"
WIRE_HEADER_SIZE = 5


@dataclass(frozen=True)
class RegisteredSchema:
    subject: str
    schema_id: int
    version: int


def encode_wire_frame(schema_id: int, avro_payload: bytes) -> bytes:
    """Pack Confluent Wire Format header (magic byte 0x00 + 4-byte big-endian schema ID) + payload."""
    if schema_id < 0:
        raise ValueError("schema_id must be non-negative")
    return struct.pack(WIRE_HEADER_FORMAT, CONFLUENT_MAGIC_BYTE, schema_id) + avro_payload


def decode_wire_header(frame: bytes) -> tuple[int, int, bytes]:
    """Unpack Confluent Wire Format frame into (magic_byte, schema_id, payload)."""
    if len(frame) < WIRE_HEADER_SIZE:
        raise ValueError("Confluent wire frame is shorter than 5 bytes")
    magic, schema_id = struct.unpack(WIRE_HEADER_FORMAT, frame[:WIRE_HEADER_SIZE])
    if magic != CONFLUENT_MAGIC_BYTE:
        raise ValueError(f"Invalid Confluent magic byte: {magic:#x}")
    return magic, schema_id, frame[WIRE_HEADER_SIZE:]


class SchemaRegistryClient:
    """Minimal Confluent Schema Registry REST client for Avro schema registration."""

    def __init__(
        self,
        base_url: str,
        timeout_seconds: float = 5.0,
        session: Optional[requests.Session] = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout_seconds = timeout_seconds
        self._session = session or requests.Session()

    def register_avro_schema(
        self, subject: str, schema_dict: dict[str, Any]
    ) -> RegisteredSchema:
        schema_str = json.dumps(schema_dict, separators=(",", ":"))
        register_url = f"{self.base_url}/subjects/{subject}/versions"
        headers = {"Content-Type": "application/vnd.schemaregistry.v1+json"}

        resp = self._session.post(
            register_url,
            headers=headers,
            json={"schema": schema_str, "schemaType": "AVRO"},
            timeout=self.timeout_seconds,
        )
        resp.raise_for_status()
        schema_id = int(resp.json()["id"])

        version = 1
        try:
            ver_resp = self._session.post(
                f"{self.base_url}/subjects/{subject}",
                headers=headers,
                json={"schema": schema_str, "schemaType": "AVRO"},
                timeout=self.timeout_seconds,
            )
            if ver_resp.ok:
                version = int(ver_resp.json().get("version", 1))
        except requests.RequestException:
            logger.debug("Could not fetch schema version metadata; defaulting to 1")

        logger.info(
            "Registered Avro schema in Schema Registry",
            extra={
                "subject": subject,
                "schema_id": schema_id,
                "schema_version": version,
            },
        )
        return RegisteredSchema(subject=subject, schema_id=schema_id, version=version)

    def health_check(self) -> bool:
        try:
            resp = self._session.get(
                f"{self.base_url}/subjects", timeout=self.timeout_seconds
            )
            return resp.ok
        except requests.RequestException:
            return False


class ConfluentAvroSerializer:
    """Serializes MovieEvent records into Confluent Avro wire format compatible with ClickHouse AvroConfluent."""

    def __init__(
        self,
        schema_dict: dict[str, Any],
        schema_id: int,
        avro_encoder: Optional[Callable[[dict[str, Any], dict[str, Any]], bytes]] = None,
    ) -> None:
        self.schema_dict = schema_dict
        self.schema_id = schema_id
        self._avro_encoder = avro_encoder
        self._parsed_schema: Optional[dict[str, Any]] = None

        if self._avro_encoder is None:
            import fastavro  # type: ignore

            self._parsed_schema = fastavro.parse_schema(schema_dict)

    def serialize(self, record: dict[str, Any]) -> bytes:
        validate_record_against_avsc(record, self.schema_dict)

        if self._avro_encoder is not None:
            payload = self._avro_encoder(record, self.schema_dict)
        else:
            import fastavro  # type: ignore

            buffer = io.BytesIO()
            fastavro.schemaless_writer(buffer, self._parsed_schema, record)
            payload = buffer.getvalue()

        return encode_wire_frame(self.schema_id, payload)
