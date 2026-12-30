import hashlib
import json
import re
from collections.abc import Mapping, Sequence
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, field_validator, model_validator

from pit_research.db.temporal import ensure_utc
from pit_research.ingestion.base import RawPayloadStore

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_DISALLOWED_RAW_BLOB_KEYS: frozenset[str] = frozenset(
    {
        "raw_html",
        "raw_xml",
        "raw_pdf",
        "raw_bytes",
        "raw_payload",
        "raw_body",
        "raw_document",
        "full_text",
        "document_body",
    }
)
_MAX_EVIDENCE_STRING_LEN = 4096
_MAX_SOURCE_REF_LEN = 512
_MAX_RAW_REF_LEN = 1024


class EvidenceRef(BaseModel):
    model_config = ConfigDict(frozen=True)

    raw_payload_reference: str
    payload_sha256: str
    source_provider: str
    source_record_id: str
    source_ref: str
    filed_at_utc: datetime
    source_published_at: datetime
    source_timezone: str
    next_exec_session_open_utc: datetime
    reporting_period_end: date | None = None
    filing_id: UUID | None = None
    source_url: str | None = None

    @field_validator("raw_payload_reference")
    @classmethod
    def _validate_raw_ref(cls, value: str) -> str:
        return verify_raw_payload_reference(value)

    @field_validator("payload_sha256")
    @classmethod
    def _validate_sha256(cls, value: str) -> str:
        normalized = value.strip().lower()
        if _SHA256_RE.match(normalized) is None:
            raise ValueError("payload_sha256 must be a 64-character lowercase hexadecimal SHA-256 digest.")
        return normalized

    @field_validator("source_provider", "source_record_id", "source_timezone")
    @classmethod
    def _validate_non_empty(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("Provenance field cannot be empty.")
        return cleaned

    @field_validator("source_ref")
    @classmethod
    def _validate_source_ref(cls, value: str) -> str:
        return sanitize_source_ref(value)

    @model_validator(mode="after")
    def _validate_timestamps(self) -> "EvidenceRef":
        filed = ensure_utc(self.filed_at_utc)
        src_pub = ensure_utc(self.source_published_at)
        nxt = ensure_utc(self.next_exec_session_open_utc)
        if nxt < filed:
            raise ValueError(
                f"Look-ahead violation: next_exec_session_open_utc ({nxt.isoformat()}) "
                f"< filed_at_utc ({filed.isoformat()})."
            )
        object.__setattr__(self, "filed_at_utc", filed)
        object.__setattr__(self, "source_published_at", src_pub)
        object.__setattr__(self, "next_exec_session_open_utc", nxt)
        return self


def verify_raw_payload_reference(
    raw_payload_reference: str,
    *,
    payload_sha256: str | None = None,
    verify_file_exists: bool = False,
) -> str:
    cleaned = raw_payload_reference.strip()
    if not cleaned:
        raise ValueError("raw_payload_reference must be a non-empty RawPayloadStore path or URI.")
    if len(cleaned) > _MAX_RAW_REF_LEN:
        raise ValueError("raw_payload_reference exceeds maximum path/URI length.")
    if "\n" in cleaned or "\r" in cleaned or cleaned.startswith(("<", "{", "[")):
        raise ValueError("raw_payload_reference must reference stored payloads, never embed raw payload blobs.")
    if payload_sha256 is not None:
        normalized_sha = payload_sha256.strip().lower()
        if _SHA256_RE.match(normalized_sha) is None:
            raise ValueError("payload_sha256 must be a 64-character hex digest.")
    if verify_file_exists:
        candidate = Path(cleaned)
        if not candidate.is_file():
            raise FileNotFoundError(f"Referenced raw payload file does not exist: {cleaned}")
        if payload_sha256 is not None:
            actual = hashlib.sha256(candidate.read_bytes()).hexdigest()
            if actual != payload_sha256.strip().lower():
                raise ValueError(
                    f"SHA-256 mismatch for {cleaned}: expected {payload_sha256.lower()}, got {actual}."
                )
    return cleaned


def sanitize_source_ref(source_ref: str, fallback_ref: str | None = None) -> str:
    cleaned = source_ref.strip()
    if not cleaned and fallback_ref is not None:
        cleaned = fallback_ref.strip()
    if not cleaned:
        raise ValueError("source_ref cannot be empty.")
    return cleaned[:_MAX_SOURCE_REF_LEN]


def _sanitize_value(value: Any, *, key_name: str | None = None) -> Any:
    if key_name is not None and key_name.lower() in _DISALLOWED_RAW_BLOB_KEYS:
        raise ValueError(f"Evidence must not duplicate raw payload field '{key_name}'.")
    if value is None or isinstance(value, (bool, int, float)):
        return value
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, datetime):
        return ensure_utc(value).isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, str):
        if len(value) > _MAX_EVIDENCE_STRING_LEN:
            raise ValueError(
                f"Evidence string field '{key_name or '<value>'}' exceeds {_MAX_EVIDENCE_STRING_LEN} chars; "
                "reference RawPayloadStore instead of duplicating raw payloads."
            )
        return value
    if isinstance(value, Mapping):
        return {str(k): _sanitize_value(v, key_name=str(k)) for k, v in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_sanitize_value(item) for item in value]
    return str(value)[:_MAX_EVIDENCE_STRING_LEN]


def sanitize_evidence_details(details: Mapping[str, Any] | None) -> dict[str, Any]:
    if not details:
        return {}
    sanitized = _sanitize_value(dict(details))
    if not isinstance(sanitized, dict):
        raise ValueError("Sanitized evidence details must be a JSON object.")
    return sanitized


def build_provenance_evidence(
    ref: EvidenceRef,
    *,
    details: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "raw_payload_reference": ref.raw_payload_reference,
        "payload_sha256": ref.payload_sha256,
        "source_provider": ref.source_provider,
        "source_record_id": ref.source_record_id,
        "source_ref": ref.source_ref,
        "source_url": ref.source_url,
        "filed_at_utc": ref.filed_at_utc.isoformat(),
        "source_published_at": ref.source_published_at.isoformat(),
        "source_timezone": ref.source_timezone,
        "next_exec_session_open_utc": ref.next_exec_session_open_utc.isoformat(),
        "reporting_period_end": ref.reporting_period_end.isoformat() if ref.reporting_period_end else None,
        "filing_id": str(ref.filing_id) if ref.filing_id else None,
        "details": sanitize_evidence_details(details),
    }
    return payload


def register_or_reference_payload(
    payload_store: RawPayloadStore,
    provider: str,
    category: str,
    payload: bytes | str | Any | None = None,
    *,
    ext: str = "json",
    existing_ref: str | None = None,
    existing_sha256: str | None = None,
) -> tuple[str, str]:
    if existing_ref and existing_sha256:
        verified_ref = verify_raw_payload_reference(existing_ref, payload_sha256=existing_sha256)
        return verified_ref, existing_sha256.strip().lower()
    if payload is None:
        raise ValueError("Either existing_ref+existing_sha256 or payload must be provided.")
    if isinstance(payload, bytes):
        return payload_store.save_bytes(provider, category, payload, ext=ext)
    if isinstance(payload, str):
        return payload_store.save_bytes(provider, category, payload.encode("utf-8"), ext=ext)
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str).encode("utf-8")
    return payload_store.save_bytes(provider, category, encoded, ext="json")


def format_evidence_summary(
    flag_type: str,
    summary_parts: Sequence[str],
    *,
    max_length: int = 1000,
) -> str:
    cleaned_parts = [part.strip() for part in summary_parts if part and part.strip()]
    prefix = f"[{flag_type.strip()}]"
    body = "; ".join(cleaned_parts)
    combined = f"{prefix} {body}".strip() if body else prefix
    return combined[:max_length]
