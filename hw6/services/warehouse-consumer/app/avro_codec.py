from __future__ import annotations

import io
import json
import logging
import struct
from dataclasses import dataclass
from typing import Any, Callable, Optional

from .models import EventDeserializationError

logger = logging.getLogger("warehouse.avro")

CONFLUENT_MAGIC_BYTE = 0x00
CONFLUENT_HEADER_FMT = ">bI"
CONFLUENT_HEADER_SIZE = 5


@dataclass(frozen=True)
class DecodedAvroMessage:
    schema_id: int
    schema_version: int
    payload: dict[str, Any]


def unpack_confluent_wire_format(raw_bytes: bytes) -> tuple[int, bytes]:
    """Parse Confluent Wire Format: 1 magic byte (0x00) + 4-byte big-endian schema_id + Avro body."""
    if not raw_bytes or len(raw_bytes) <= CONFLUENT_HEADER_SIZE:
        raise EventDeserializationError(
            f"Payload too short for Confluent Avro wire format ({len(raw_bytes or b'')} bytes)"
        )
    magic, schema_id = struct.unpack(CONFLUENT_HEADER_FMT, raw_bytes[:CONFLUENT_HEADER_SIZE])
    if magic != CONFLUENT_MAGIC_BYTE:
        raise EventDeserializationError(
            f"Invalid Confluent magic byte: expected 0x00, got 0x{magic & 0xFF:02x}"
        )
    return schema_id, raw_bytes[CONFLUENT_HEADER_SIZE:]


def infer_schema_version_from_schema(schema_dict: dict[str, Any]) -> int:
    """Fallback version detection from schema fields when registry version lookup is unavailable."""
    field_names = {f.get("name") for f in schema_dict.get("fields", []) if isinstance(f, dict)}
    return 2 if "supplier_id" in field_names else 1


class SchemaRegistryAvroDeserializer:
    """Confluent Schema Registry + fastavro deserializer supporting V1 & V2 simultaneously."""

    def __init__(
        self,
        schema_registry_url: str,
        subject: str = "warehouse-events-value",
        http_get: Optional[Callable[[str], Any]] = None,
    ) -> None:
        self.schema_registry_url = schema_registry_url.rstrip("/")
        self.subject = subject
        self._http_get = http_get
        self._schema_cache: dict[int, tuple[dict[str, Any], Any, int]] = {}

    def _fetch_json(self, path: str) -> Any:
        url = f"{self.schema_registry_url}{path}"
        if self._http_get is not None:
            return self._http_get(url)
        import requests

        resp = requests.get(url, timeout=5)
        if resp.status_code != 200:
            raise EventDeserializationError(
                f"Schema Registry GET {path} returned HTTP {resp.status_code}: {resp.text}"
            )
        return resp.json()

    def _resolve_version(self, schema_id: int, schema_dict: dict[str, Any]) -> int:
        try:
            versions = self._fetch_json(f"/subjects/{self.subject}/versions")
            if isinstance(versions, list):
                for ver in versions:
                    meta = self._fetch_json(f"/subjects/{self.subject}/versions/{ver}")
                    if isinstance(meta, dict) and meta.get("id") == schema_id:
                        return int(ver)
        except Exception as exc:
            logger.debug("Could not resolve subject version for schema_id=%s: %s", schema_id, exc)
        return infer_schema_version_from_schema(schema_dict)

    def get_schema_entry(self, schema_id: int) -> tuple[dict[str, Any], Any, int]:
        if schema_id in self._schema_cache:
            return self._schema_cache[schema_id]

        data = self._fetch_json(f"/schemas/ids/{schema_id}")
        raw_schema = data.get("schema") if isinstance(data, dict) else None
        if not isinstance(raw_schema, str):
            raise EventDeserializationError(
                f"Schema Registry returned invalid schema payload for id={schema_id}"
            )
        try:
            schema_dict = json.loads(raw_schema)
        except json.JSONDecodeError as exc:
            raise EventDeserializationError(
                f"Invalid JSON schema returned for id={schema_id}: {exc}"
            ) from exc

        import fastavro

        parsed_schema = fastavro.parse_schema(schema_dict)
        version = self._resolve_version(schema_id, schema_dict)
        entry = (schema_dict, parsed_schema, version)
        self._schema_cache[schema_id] = entry
        logger.info(
            "Cached Avro schema_id=%d as version=%d (has_supplier_id=%s)",
            schema_id,
            version,
            "supplier_id" in {f.get("name") for f in schema_dict.get("fields", [])},
        )
        return entry

    def deserialize(self, raw_bytes: bytes) -> DecodedAvroMessage:
        schema_id, avro_body = unpack_confluent_wire_format(raw_bytes)
        _, parsed_schema, schema_version = self.get_schema_entry(schema_id)

        try:
            import fastavro

            record = fastavro.schemaless_reader(io.BytesIO(avro_body), parsed_schema)
        except Exception as exc:
            raise EventDeserializationError(
                f"Avro schemaless_reader failed for schema_id={schema_id}: {exc}"
            ) from exc

        if not isinstance(record, dict):
            raise EventDeserializationError(
                f"Decoded Avro record is not a dict (got {type(record).__name__})"
            )

        # Explicit handling of V1 vs V2 decoded records:
        if schema_version == 1:
            record.pop("supplier_id", None)
        else:
            record.setdefault("supplier_id", None)

        return DecodedAvroMessage(
            schema_id=schema_id,
            schema_version=schema_version,
            payload=record,
        )
