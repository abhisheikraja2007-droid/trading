from datetime import date, datetime
from decimal import Decimal
from typing import Any, Literal, Protocol, runtime_checkable
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator

from pit_research.db.temporal import OPEN_ENDED_VALID_TO, ensure_utc
from pit_research.ingestion.contracts import EntityTarget

ForensicSeverity = Literal["LOW", "MEDIUM", "HIGH", "CRITICAL"]
ForensicCategory = Literal[
    "RESTATEMENT",
    "LATE_FILING",
    "AUDITOR",
    "ACCRUALS_XBRL",
    "INSIDER_PLEDGE",
    "GOVERNANCE",
    "RATING_DISTRESS",
]
DetectionStatus = Literal["TRIGGERED", "INDETERMINATE_MISSING_DATA", "CLEARED"]
ExposureStatus = Literal["COMPUTED", "INSUFFICIENT_HISTORY", "MISSING_FACTOR_DATA"]
ModelFamily = Literal["OLS_LINEAR", "LOGIT_BINARY"]
TargetName = Literal["market_car_t5", "market_car_t30", "dir_t5", "dir_t30"]


class ForensicRuleSpec(BaseModel):
    model_config = ConfigDict(frozen=True)

    rule_id: str
    rule_version: str
    market: Literal["US", "IN", "ALL"]
    category: ForensicCategory
    severity: ForensicSeverity
    description: str
    parameters: dict[str, Any] = Field(default_factory=dict)
    valid_from: datetime
    valid_to: datetime = OPEN_ENDED_VALID_TO

    @model_validator(mode="after")
    def _validate_temporal_bounds(self) -> "ForensicRuleSpec":
        vf = ensure_utc(self.valid_from)
        vt = ensure_utc(self.valid_to)
        if vt <= vf:
            raise ValueError("ForensicRuleSpec valid_to must strictly exceed valid_from.")
        object.__setattr__(self, "valid_from", vf)
        object.__setattr__(self, "valid_to", vt)
        return self


class ForensicFlagCandidate(BaseModel):
    model_config = ConfigDict(frozen=True)

    entity_id: UUID
    filing_id: UUID | None = None
    market: Literal["US", "IN"]
    exchange: str
    rule_id: str
    rule_version: str
    category: ForensicCategory
    severity: ForensicSeverity
    score: Decimal | None = None
    source_published_at: datetime
    source_timezone: str
    published_at_utc: datetime
    next_exec_session_open_utc: datetime
    reporting_period_end: date | None = None
    source_provider: str
    source_record_id: str
    evidence_summary: str
    evidence_json: dict[str, Any] = Field(default_factory=dict)
    raw_payload_reference: str
    payload_sha256: str
    retrieved_at_utc: datetime
    detection_status: DetectionStatus = "TRIGGERED"

    @model_validator(mode="after")
    def _validate_pit_timestamps(self) -> "ForensicFlagCandidate":
        pub = ensure_utc(self.published_at_utc)
        exec_open = ensure_utc(self.next_exec_session_open_utc)
        ret = ensure_utc(self.retrieved_at_utc)
        src_pub = ensure_utc(self.source_published_at)
        if exec_open < pub:
            raise ValueError("next_exec_session_open_utc cannot precede published_at_utc.")
        object.__setattr__(self, "published_at_utc", pub)
        object.__setattr__(self, "next_exec_session_open_utc", exec_open)
        object.__setattr__(self, "retrieved_at_utc", ret)
        object.__setattr__(self, "source_published_at", src_pub)
        return self


class ForensicDetectorResult(BaseModel):
    worker_name: str
    market: Literal["US", "IN"]
    entities_evaluated: int = 0
    flags_triggered: int = 0
    flags_indeterminate: int = 0
    candidates: list[ForensicFlagCandidate] = Field(default_factory=list)
    issues: list[str] = Field(default_factory=list)


class MacroFactorDefinition(BaseModel):
    model_config = ConfigDict(frozen=True)

    factor_id: str
    name: str
    market: Literal["US", "IN", "GLOBAL"]
    frequency: Literal["DAILY", "MONTHLY"]
    units: str
    source_provider: str
    source_ticker: str
    publication_lag_days: int = 0


class MacroObservationCandidate(BaseModel):
    model_config = ConfigDict(frozen=True)

    factor_id: str
    observation_date: date
    value: Decimal | None = None
    return_1d: float | None = None
    source_published_at: datetime
    source_timezone: str
    published_at_utc: datetime
    retrieved_at_utc: datetime
    raw_payload_reference: str
    payload_sha256: str
    is_missing: bool = False
    processing_version: str


class MacroExposureRecord(BaseModel):
    model_config = ConfigDict(frozen=True)

    entity_id: UUID
    factor_id: str
    exchange: str
    window_sessions: int
    as_of_date: date
    as_of_utc: datetime
    valid_from: datetime
    valid_to: datetime
    sample_size: int
    rolling_corr: float | None = None
    rolling_beta: float | None = None
    beta_std_error: float | None = None
    t_statistic: float | None = None
    p_value: float | None = None
    r_squared: float | None = None
    is_significant_5pct: bool | None = None
    exposure_status: ExposureStatus
    calculation_version: str
    computed_at_utc: datetime
    lineage_json: dict[str, Any] = Field(default_factory=dict)


class ValidationConfig(BaseModel):
    model_config = ConfigDict(frozen=True)

    run_name: str
    target_name: TargetName
    horizon_days: int
    model_family: ModelFamily
    purge_sessions: int = 30
    embargo_sessions: int = 30
    min_train_events: int = 120
    n_splits: int = 5
    feature_spec_version: str = "phase2_features_v1.0.0"
    calculation_version: str = "phase2_val_v1.0.0"


class FoldResult(BaseModel):
    fold_index: int
    train_start_utc: datetime
    train_end_utc: datetime
    purge_end_utc: datetime
    test_start_utc: datetime
    test_end_utc: datetime
    n_train_raw: int
    n_purged: int
    n_train_effective: int
    n_test: int
    metrics: dict[str, float | None] = Field(default_factory=dict)
    coefficients: dict[str, float] = Field(default_factory=dict)


class PredictionRecord(BaseModel):
    fold_index: int
    event_id: UUID
    entity_id: UUID
    market: Literal["US", "IN"]
    event_anchor_utc: datetime
    horizon_days: int
    y_true: float | None = None
    y_pred: float
    y_prob: float | None = None
    features_as_of_utc: datetime
    features: dict[str, float] = Field(default_factory=dict)


class LeakageAuditReport(BaseModel):
    passed: bool
    checks_run: int
    failures: list[str] = Field(default_factory=list)
    details: dict[str, Any] = Field(default_factory=dict)


class WalkForwardSummary(BaseModel):
    run_id: UUID
    config: ValidationConfig
    folds: list[FoldResult] = Field(default_factory=list)
    predictions: list[PredictionRecord] = Field(default_factory=list)
    overall_metrics: dict[str, float | None] = Field(default_factory=dict)
    leakage_audit: LeakageAuditReport


@runtime_checkable
class BaseForensicWorker(Protocol):
    worker_name: str
    market: Literal["US", "IN"]

    def detect_for_entity(
        self,
        target: EntityTarget,
        rules: list[ForensicRuleSpec],
        as_of_utc: datetime,
    ) -> ForensicDetectorResult: ...


@runtime_checkable
class MacroProviderAdapter(Protocol):
    provider_name: str

    def fetch_series(
        self,
        factor: MacroFactorDefinition,
        start_date: date,
        end_date: date,
    ) -> tuple[list[MacroObservationCandidate], list[str]]: ...
