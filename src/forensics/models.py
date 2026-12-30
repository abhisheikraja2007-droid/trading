from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator

from pit_research.db.temporal import OPEN_ENDED_VALID_TO, ensure_utc

Step1SeverityLevel = Literal["LOW", "MEDIUM", "HIGH", "CRITICAL"]
Step1FlagStatus = Literal["ACTIVE", "INDETERMINATE", "CLEARED", "SUPERSEDED", "SOURCE_UNAVAILABLE"]
Step1Market = Literal["US", "IN"]
Step1Category = Literal[
    "RESTATEMENT",
    "LATE_FILING",
    "AUDITOR",
    "ACCRUALS_XBRL",
    "INSIDER_PLEDGE",
    "GOVERNANCE",
    "RATING_DISTRESS",
]

DETECTOR_VERSION_STEP1 = "step1_v1.0.0"
DEFAULT_RULE_VALID_FROM = datetime(2020, 1, 1, tzinfo=UTC)


class RuleConfigRecord(BaseModel):
    model_config = ConfigDict(frozen=True)

    rule_id: str
    flag_type: str
    rule_version: str
    detector_version: str = DETECTOR_VERSION_STEP1
    market: Literal["US", "IN", "ALL"]
    category: Step1Category
    severity_level: Step1SeverityLevel
    threshold_value: Decimal | None = None
    metric_unit: str | None = None
    description: str
    parameters: dict[str, Any] = Field(default_factory=dict)
    valid_from: datetime = DEFAULT_RULE_VALID_FROM
    valid_to: datetime = OPEN_ENDED_VALID_TO

    @model_validator(mode="after")
    def _validate_bounds(self) -> "RuleConfigRecord":
        vf = ensure_utc(self.valid_from)
        vt = ensure_utc(self.valid_to)
        if vt <= vf:
            raise ValueError("valid_to must strictly exceed valid_from.")
        object.__setattr__(self, "valid_from", vf)
        object.__setattr__(self, "valid_to", vt)
        return self


class Step1ForensicFlag(BaseModel):
    model_config = ConfigDict(frozen=True)

    entity_id: UUID
    filing_id: UUID | None = None
    flag_type: str
    market: Step1Market
    exchange: str
    rule_id: str
    rule_version: str
    detector_version: str = DETECTOR_VERSION_STEP1
    category: Step1Category
    severity_score: Decimal
    severity_level: Step1SeverityLevel
    metric_value: Decimal | None = None
    threshold_value: Decimal | None = None
    metric_unit: str | None = None
    filed_at_utc: datetime
    source_published_at: datetime
    source_timezone: str
    next_exec_session_open_utc: datetime
    reporting_period_end: date | None = None
    source_ref: str
    source_record_id: str
    source_provider: str
    payload_sha256: str
    evidence: dict[str, Any] = Field(default_factory=dict)
    evidence_summary: str
    flag_status: Step1FlagStatus = "ACTIVE"

    @model_validator(mode="after")
    def _validate_pit(self) -> "Step1ForensicFlag":
        filed = ensure_utc(self.filed_at_utc)
        src_pub = ensure_utc(self.source_published_at)
        nxt = ensure_utc(self.next_exec_session_open_utc)
        if nxt < filed:
            raise ValueError(
                f"Look-ahead violation: next_exec_session_open_utc ({nxt.isoformat()}) "
                f"< filed_at_utc ({filed.isoformat()})."
            )
        if self.severity_score < Decimal("0") or self.severity_score > Decimal("100"):
            raise ValueError("severity_score must be in [0, 100].")
        object.__setattr__(self, "filed_at_utc", filed)
        object.__setattr__(self, "source_published_at", src_pub)
        object.__setattr__(self, "next_exec_session_open_utc", nxt)
        return self


class Step1DetectorReport(BaseModel):
    worker_name: str
    market: Step1Market
    entities_evaluated: int = 0
    flags: list[Step1ForensicFlag] = Field(default_factory=list)
    diagnostics: list[dict[str, Any]] = Field(default_factory=list)
