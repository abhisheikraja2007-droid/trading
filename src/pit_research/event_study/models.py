from datetime import date, datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, Field, model_validator


class PricePoint(BaseModel):
    trade_date: date
    open: float | None = None
    close: float | None = None


class EventInput(BaseModel):
    filing_id: UUID
    entity_id: UUID
    symbol: str
    exchange: str
    filing_type: str
    published_at_utc: datetime
    next_exec_session_open_utc: datetime
    event_date: date
    stock_prices: list[PricePoint]
    benchmark_prices: list[PricePoint]


class EventStudyConfig(BaseModel):
    name: str
    market: Literal["US", "IN"]
    benchmark_entity_id: UUID
    model_type: Literal["MARKET_MODEL", "MARKET_ADJUSTED", "MEAN_ADJUSTED"] = "MARKET_MODEL"
    return_type: Literal["SIMPLE", "LOG"] = "SIMPLE"
    estimation_start: int = -250
    estimation_end: int = -21
    event_start: int = -5
    event_end: int = 5
    min_estimation_obs: int = Field(default=60, ge=10)

    @model_validator(mode="after")
    def _validate_windows(self) -> "EventStudyConfig":
        if self.estimation_start >= self.estimation_end:
            raise ValueError("estimation_start must be strictly less than estimation_end")
        if self.estimation_end >= self.event_start:
            raise ValueError("estimation_end must precede event_start to prevent window contamination")
        if self.event_start > 0 or self.event_end < 0:
            raise ValueError("event window must include rel_day 0")
        return self


class ObservationResult(BaseModel):
    filing_id: UUID
    entity_id: UUID
    symbol: str
    event_date: date
    next_exec_session_open_utc: datetime
    rel_day: int
    trade_date: date
    stock_return: float
    benchmark_return: float
    expected_return: float
    abnormal_return: float
    cumulative_abnormal_return: float
    buy_and_hold_abnormal_return: float
    alpha: float | None = None
    beta: float | None = None
    estimation_obs_count: int
    data_quality_status: str = "VERIFIED"


class DailyAggregate(BaseModel):
    rel_day: int
    n_events: int
    mean_ar: float
    mean_car: float
    mean_bhar: float
    std_ar: float | None = None
    cross_sectional_t: float | None = None
    cross_sectional_p: float | None = None
    patell_z: float | None = None
    bmp_t: float | None = None


class SkippedEvent(BaseModel):
    filing_id: UUID
    symbol: str
    reason: str


class EventStudyResult(BaseModel):
    run_id: UUID
    config: EventStudyConfig
    n_events_input: int
    n_events_valid: int
    skipped_events: list[SkippedEvent]
    daily_aggregates: list[DailyAggregate]
    observations: list[ObservationResult]
    summary_stats: dict[str, float | int | str | None]
