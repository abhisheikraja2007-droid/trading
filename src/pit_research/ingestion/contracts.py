from datetime import UTC, date, datetime
from typing import Any, Literal, Protocol, runtime_checkable
from uuid import UUID

from pydantic import BaseModel, Field

from pit_research.ingestion.base import (
    IngestedCorporateAction,
    IngestedFiling,
    IngestedOhlcvBar,
)

WorkerStatus = Literal["OK", "PARTIAL", "BLOCKED", "FAILED"]

FailureReason = Literal[
    "NO_SOURCE_RECORD",
    "SOURCE_INACCESSIBLE",
    "UNSUPPORTED_IDENTIFIER",
    "HISTORICAL_COVERAGE_UNAVAILABLE",
    "PARSING_FAILURE",
]

DataDomain = Literal["FILINGS", "PRICES", "CORPORATE_ACTIONS"]

VALID_FAILURE_REASONS: tuple[FailureReason, ...] = (
    "NO_SOURCE_RECORD",
    "SOURCE_INACCESSIBLE",
    "UNSUPPORTED_IDENTIFIER",
    "HISTORICAL_COVERAGE_UNAVAILABLE",
    "PARSING_FAILURE",
)


class FilingRecord(IngestedFiling):
    document_metadata: dict[str, Any] | None = None


class EntityTarget(BaseModel):
    entity_id: UUID
    market: Literal["US", "IN"]
    exchange: str
    ticker: str
    cik: str | None = None
    isin: str | None = None
    bse_scrip_code: str | None = None
    yahoo_symbol: str | None = None
    currency: str = "USD"
    entity_type: str = "EQUITY"
    status: str = "ACTIVE"


class IngestionIssue(BaseModel):
    entity_id: UUID | None = None
    ticker: str | None = None
    exchange: str | None = None
    source_provider: str
    failure_reason: FailureReason
    status: WorkerStatus = "FAILED"
    message: str
    http_status: int | None = None
    source_url: str | None = None
    details: dict[str, Any] = Field(default_factory=dict)
    occurred_at_utc: datetime = Field(default_factory=lambda: datetime.now(UTC))


class ProviderFetchResult(BaseModel):
    provider: str
    status: WorkerStatus
    filings: list[IngestedFiling] = Field(default_factory=list)
    ohlcv_bars: list[IngestedOhlcvBar] = Field(default_factory=list)
    corporate_actions: list[IngestedCorporateAction] = Field(default_factory=list)
    structured_issues: list[IngestionIssue] = Field(default_factory=list)
    issues: list[str] = Field(default_factory=list)
    retries_attempted: int = 0
    metadata: dict[str, Any] = Field(default_factory=dict)


class IngestionMetrics(BaseModel):
    run_id: UUID
    worker_name: str
    market: Literal["US", "IN", "ALL"]
    started_at_utc: datetime
    finished_at_utc: datetime | None = None
    duration_seconds: float = 0.0
    entities_total: int = 0
    entities_succeeded: int = 0
    entities_partial: int = 0
    entities_blocked: int = 0
    entities_failed: int = 0
    filings_fetched: int = 0
    filings_persisted: int = 0
    filings_rejected: int = 0
    ohlcv_bars_fetched: int = 0
    ohlcv_bars_persisted: int = 0
    corporate_actions_fetched: int = 0
    corporate_actions_persisted: int = 0
    missing_bars_flagged: int = 0
    retries_attempted: int = 0
    http_requests_total: int = 0
    failure_breakdown: dict[FailureReason, int] = Field(default_factory=dict)
    provider_statuses: dict[str, WorkerStatus] = Field(default_factory=dict)


@runtime_checkable
class FilingProviderAdapter(Protocol):
    provider_name: str

    def fetch_filings(
        self,
        target: EntityTarget,
        start_date: date,
        end_date: date,
        target_forms: set[str] | None = None,
    ) -> ProviderFetchResult: ...


@runtime_checkable
class PriceProviderAdapter(Protocol):
    provider_name: str

    def fetch_daily_history(
        self,
        entity_id: UUID,
        symbol: str,
        exchange: str,
        currency: str,
        start_date: date,
        end_date: date,
    ) -> tuple[list[IngestedOhlcvBar], list[IngestedCorporateAction], list[str]]: ...


@runtime_checkable
class BaseMarketWorker(Protocol):
    worker_name: str
    market: Literal["US", "IN"]

    def ingest_entity(
        self,
        target: EntityTarget,
        start_date: date,
        end_date: date,
        target_forms: set[str] | None = None,
    ) -> ProviderFetchResult: ...
