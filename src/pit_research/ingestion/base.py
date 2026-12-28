import hashlib
import json
import threading
import time
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import UUID

from pydantic import BaseModel, Field, field_validator

from pit_research.db.temporal import ensure_utc


class RawPayloadStore:
    def __init__(self, base_dir: Path) -> None:
        self.base_dir = base_dir

    def save_bytes(self, provider: str, category: str, payload: bytes, ext: str = "json") -> tuple[str, str]:
        digest = hashlib.sha256(payload).hexdigest()
        day_dir = datetime.now(UTC).strftime("%Y-%m-%d")
        target_dir = self.base_dir / provider / category / day_dir
        target_dir.mkdir(parents=True, exist_ok=True)
        target_path = target_dir / f"{digest}.{ext}"
        if not target_path.exists():
            target_path.write_bytes(payload)
        return str(target_path), digest

    def save_json(self, provider: str, category: str, data: Any) -> tuple[str, str]:
        encoded = json.dumps(data, sort_keys=True, separators=(",", ":"), default=str).encode("utf-8")
        return self.save_bytes(provider, category, encoded, ext="json")


class TokenBucketRateLimiter:
    def __init__(self, rate_per_second: float) -> None:
        if rate_per_second <= 0:
            raise ValueError("rate_per_second must be positive")
        self._min_interval = 1.0 / rate_per_second
        self._lock = threading.Lock()
        self._last_call = 0.0

    def acquire(self) -> None:
        with self._lock:
            now = time.monotonic()
            elapsed = now - self._last_call
            if elapsed < self._min_interval:
                time.sleep(self._min_interval - elapsed)
            self._last_call = time.monotonic()


class IngestedFiling(BaseModel):
    entity_id: UUID
    market: str
    exchange: str
    filing_type: str
    headline: str | None = None
    period_end_date: date | None = None
    source_published_at: datetime
    source_timezone: str
    published_at_utc: datetime
    next_exec_session_open_utc: datetime
    next_exec_session_date: date
    source_provider: str
    source_record_id: str
    source_url: str | None = None
    retrieved_at_utc: datetime
    raw_payload_ref: str
    payload_sha256: str
    processing_version: str
    data_quality_status: str = "VERIFIED"

    @field_validator(
        "source_published_at",
        "published_at_utc",
        "next_exec_session_open_utc",
        "retrieved_at_utc",
    )
    @classmethod
    def _validate_tz_aware(cls, val: datetime) -> datetime:
        return ensure_utc(val)


class IngestedOhlcvBar(BaseModel):
    entity_id: UUID
    exchange: str
    trade_date: date
    trade_ts_utc: datetime
    open: Decimal | None = None
    high: Decimal | None = None
    low: Decimal | None = None
    close: Decimal | None = None
    adj_close: Decimal | None = None
    volume: int | None = None
    currency: str
    adjustment_methodology: str
    is_missing: bool = False
    source_provider: str
    source_record_id: str
    retrieved_at_utc: datetime
    raw_payload_ref: str
    processing_version: str
    data_quality_status: str = "VERIFIED"

    @field_validator("trade_ts_utc", "retrieved_at_utc")
    @classmethod
    def _validate_tz_aware(cls, val: datetime) -> datetime:
        return ensure_utc(val)


class IngestedCorporateAction(BaseModel):
    entity_id: UUID
    action_type: str
    ex_date: date
    record_date: date | None = None
    pay_date: date | None = None
    effective_at_utc: datetime
    announced_at_utc: datetime | None = None
    ratio_numerator: Decimal | None = None
    ratio_denominator: Decimal | None = None
    cash_amount: Decimal | None = None
    currency: str | None = None
    adjustment_methodology: str
    source_provider: str
    source_record_id: str
    source_published_at: datetime
    source_timezone: str
    retrieved_at_utc: datetime
    raw_payload_ref: str
    processing_version: str
    data_quality_status: str = "VERIFIED"


class IngestionResult(BaseModel):
    provider: str
    status: str
    filings_ingested: int = 0
    ohlcv_bars_ingested: int = 0
    corporate_actions_ingested: int = 0
    missing_bars_flagged: int = 0
    issues: list[str] = Field(default_factory=list)
