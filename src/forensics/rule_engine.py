from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal
from typing import Any, Literal
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict
from sqlalchemy import and_, select
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.orm import Session

from forensics.evidence import sanitize_evidence_details, sanitize_source_ref, verify_raw_payload_reference
from forensics.models import (
    DEFAULT_RULE_VALID_FROM,
    DETECTOR_VERSION_STEP1,
    RuleConfigRecord,
    Step1FlagStatus,
    Step1ForensicFlag,
    Step1Market,
    Step1SeverityLevel,
)
from pit_research.db.models import ForensicFlag, ForensicRuleVersion
from pit_research.db.temporal import OPEN_ENDED_VALID_TO, ensure_utc, is_valid_at

_SCORE_QUANT = Decimal("0.000001")

_STEP1_TO_PHASE2_DETECTION_STATUS: dict[Step1FlagStatus, str] = {
    "ACTIVE": "TRIGGERED",
    "INDETERMINATE": "INDETERMINATE_MISSING_DATA",
    "SOURCE_UNAVAILABLE": "INDETERMINATE_MISSING_DATA",
    "CLEARED": "CLEARED",
    "SUPERSEDED": "CLEARED",
}

STEP1_RULE_CATALOG: tuple[RuleConfigRecord, ...] = (
    RuleConfigRecord(
        rule_id="US_AUDITOR_RESIGNATION",
        flag_type="US_AUDITOR_RESIGNATION",
        rule_version="v1.0.0",
        detector_version=DETECTOR_VERSION_STEP1,
        market="US",
        category="AUDITOR",
        severity_level="HIGH",
        threshold_value=None,
        metric_unit=None,
        description=(
            "Detects SEC Form 8-K/8-K/A Item 4.01 changes in certifying accountant, distinguishing "
            "auditor resignation, declined reappointment, disagreements, and routine dismissal."
        ),
        parameters={
            "item_codes": ["4.01"],
            "adverse_classifications": ["RESIGNATION", "DECLINED_REAPPOINTMENT"],
            "cleared_classifications": ["DISMISSAL"],
            "severity_by_classification": {
                "RESIGNATION": "HIGH",
                "DECLINED_REAPPOINTMENT": "HIGH",
                "DISAGREEMENT_OR_REPORTABLE": "CRITICAL",
                "DISMISSAL": "LOW",
                "UNSPECIFIED_CHANGE": "MEDIUM",
            },
        },
        valid_from=DEFAULT_RULE_VALID_FROM,
        valid_to=OPEN_ENDED_VALID_TO,
    ),
    RuleConfigRecord(
        rule_id="US_ACCOUNTING_RESTATEMENT",
        flag_type="US_ACCOUNTING_RESTATEMENT",
        rule_version="v1.0.0",
        detector_version=DETECTOR_VERSION_STEP1,
        market="US",
        category="RESTATEMENT",
        severity_level="CRITICAL",
        threshold_value=None,
        metric_unit=None,
        description=(
            "Detects SEC Form 8-K/8-K/A Item 4.02 non-reliance disclosures and 10-K/A or 10-Q/A "
            "amendments, separating restatements from non-restatement explanatory amendments."
        ),
        parameters={
            "item_codes": ["4.02"],
            "amendment_forms": ["10-K/A", "10-Q/A"],
            "severity_by_classification": {
                "NON_RELIANCE_4_02": "CRITICAL",
                "RESTATEMENT_ANNOUNCEMENT": "HIGH",
                "ACCOUNTING_CORRECTION": "MEDIUM",
                "NON_RESTATEMENT_AMENDMENT": "LOW",
            },
        },
        valid_from=DEFAULT_RULE_VALID_FROM,
        valid_to=OPEN_ENDED_VALID_TO,
    ),
    RuleConfigRecord(
        rule_id="US_FORM4_CLUSTER_SELL",
        flag_type="US_FORM4_CLUSTER_SELL",
        rule_version="v1.0.0",
        detector_version=DETECTOR_VERSION_STEP1,
        market="US",
        category="INSIDER_PLEDGE",
        severity_level="HIGH",
        threshold_value=Decimal("3.000000"),
        metric_unit="INSIDER_COUNT",
        description=(
            "Detects open-market Form 4 sale clusters (transactionCode='S', excluding 10b5-1, F/M/C/G) "
            "involving at least 3 distinct insiders within 14 calendar days, anchored on max acceptanceDateTime."
        ),
        parameters={
            "window_days": 14,
            "min_distinct_insiders": 3,
            "qualifying_transaction_codes": ["S"],
            "excluded_transaction_codes": ["F", "M", "C", "G", "A"],
            "exclude_10b5_1": True,
        },
        valid_from=DEFAULT_RULE_VALID_FROM,
        valid_to=OPEN_ENDED_VALID_TO,
    ),
    RuleConfigRecord(
        rule_id="US_SBC_DILUTION",
        flag_type="US_SBC_DILUTION",
        rule_version="v1.0.0",
        detector_version=DETECTOR_VERSION_STEP1,
        market="US",
        category="ACCRUALS_XBRL",
        severity_level="MEDIUM",
        threshold_value=Decimal("0.250000"),
        metric_unit="RATIO",
        description=(
            "Detects elevated SEC XBRL stock-based compensation relative to operating cash flow "
            "(SBC / OCF >= 0.25) and YoY diluted share count growth (>= 5.0%), anchored on XBRL filed dates."
        ),
        parameters={
            "sbc_to_ocf_threshold": 0.25,
            "yoy_diluted_share_growth_threshold": 0.05,
        },
        valid_from=DEFAULT_RULE_VALID_FROM,
        valid_to=OPEN_ENDED_VALID_TO,
    ),
    RuleConfigRecord(
        rule_id="IN_AUDITOR_RESIGNATION",
        flag_type="IN_AUDITOR_RESIGNATION",
        rule_version="v1.0.0",
        detector_version=DETECTOR_VERSION_STEP1,
        market="IN",
        category="AUDITOR",
        severity_level="CRITICAL",
        threshold_value=None,
        metric_unit=None,
        description=(
            "Detects Indian statutory auditor resignation or removal disclosures on NSE/BSE, "
            "separating adverse resignations/removals from ordinary rotation or retirement."
        ),
        parameters={
            "adverse_classifications": ["RESIGNATION", "REMOVAL"],
            "non_adverse_classifications": ["RETIREMENT", "ORDINARY_ROTATION"],
        },
        valid_from=DEFAULT_RULE_VALID_FROM,
        valid_to=OPEN_ENDED_VALID_TO,
    ),
    RuleConfigRecord(
        rule_id="IN_RPT_EXPOSURE",
        flag_type="IN_RPT_EXPOSURE",
        rule_version="v1.0.0",
        detector_version=DETECTOR_VERSION_STEP1,
        market="IN",
        category="GOVERNANCE",
        severity_level="HIGH",
        threshold_value=Decimal("0.100000"),
        metric_unit="RATIO",
        description=(
            "Detects elevated Related-Party Transaction exposure (RPT / Revenue >= 0.10 or "
            "RPT / Net Worth >= 0.10) or unusual YoY RPT jumps without mixing standalone/consolidated figures."
        ),
        parameters={
            "rpt_to_revenue_threshold": 0.10,
            "rpt_to_net_worth_threshold": 0.10,
            "yoy_increase_threshold": 0.50,
        },
        valid_from=DEFAULT_RULE_VALID_FROM,
        valid_to=OPEN_ENDED_VALID_TO,
    ),
    RuleConfigRecord(
        rule_id="IN_STANDALONE_CONSOLIDATED_DIVERGENCE",
        flag_type="IN_STANDALONE_CONSOLIDATED_DIVERGENCE",
        rule_version="v1.0.0",
        detector_version=DETECTOR_VERSION_STEP1,
        market="IN",
        category="ACCRUALS_XBRL",
        severity_level="HIGH",
        threshold_value=Decimal("0.250000"),
        metric_unit="RATIO",
        description=(
            "Detects significant divergence between identical-period Consolidated and Standalone "
            "financial results (PAT or borrowings divergence >= 25%)."
        ),
        parameters={
            "pat_divergence_threshold": 0.25,
            "debt_divergence_threshold": 0.25,
        },
        valid_from=DEFAULT_RULE_VALID_FROM,
        valid_to=OPEN_ENDED_VALID_TO,
    ),
    RuleConfigRecord(
        rule_id="IN_PROMOTER_PLEDGE_SPIKE",
        flag_type="IN_PROMOTER_PLEDGE_SPIKE",
        rule_version="v1.0.0",
        detector_version=DETECTOR_VERSION_STEP1,
        market="IN",
        category="INSIDER_PLEDGE",
        severity_level="HIGH",
        threshold_value=Decimal("5.000000"),
        metric_unit="PERCENTAGE_POINTS",
        description=(
            "Detects promoter shareholding pledge spikes (QoQ increase >= 5.0 pp of promoter holding "
            "or total pledged promoter holding >= 25.0%) from NSE SHP/SAST disclosures."
        ),
        parameters={
            "qoq_pledge_increase_pp_threshold": 5.0,
            "total_pledged_pct_threshold": 25.0,
        },
        valid_from=DEFAULT_RULE_VALID_FROM,
        valid_to=OPEN_ENDED_VALID_TO,
    ),
    RuleConfigRecord(
        rule_id="IN_SEBI_ORDER",
        flag_type="IN_SEBI_ORDER",
        rule_version="v1.0.0",
        detector_version=DETECTOR_VERSION_STEP1,
        market="IN",
        category="GOVERNANCE",
        severity_level="CRITICAL",
        threshold_value=None,
        metric_unit=None,
        description=(
            "Detects official SEBI adjudication/enforcement orders and exchange regulatory order disclosures, "
            "classifying ALLEGATION_SCN, INTERIM_DIRECTION, FINAL_ORDER, and DISMISSED outcomes."
        ),
        parameters={
            "severity_by_outcome": {
                "FINAL_ORDER": "CRITICAL",
                "INTERIM_DIRECTION": "HIGH",
                "ALLEGATION_SCN": "MEDIUM",
                "DISMISSED": "LOW",
            },
        },
        valid_from=DEFAULT_RULE_VALID_FROM,
        valid_to=OPEN_ENDED_VALID_TO,
    ),
)


class ThresholdEvaluation(BaseModel):
    model_config = ConfigDict(frozen=True)

    flag_status: Step1FlagStatus
    severity_level: Step1SeverityLevel
    severity_score: Decimal
    metric_value: Decimal | None
    threshold_value: Decimal | None
    metric_unit: str | None
    reason: str


class ForensicRuleRegistry:
    def __init__(self, rules: Sequence[RuleConfigRecord] | None = None) -> None:
        source_rules = tuple(rules) if rules is not None else STEP1_RULE_CATALOG
        seen_versions: set[tuple[str, str]] = set()
        by_rule_id: dict[str, list[RuleConfigRecord]] = {}
        for rule in source_rules:
            key = (rule.rule_id, rule.rule_version)
            if key in seen_versions:
                raise ValueError(f"Duplicate forensic rule definition: {rule.rule_id}@{rule.rule_version}")
            seen_versions.add(key)
            existing_intervals = by_rule_id.setdefault(rule.rule_id, [])
            for other in existing_intervals:
                if rule.valid_from < other.valid_to and other.valid_from < rule.valid_to:
                    raise ValueError(
                        f"Overlapping validity interval for rule_id={rule.rule_id}: "
                        f"{rule.rule_version} overlaps {other.rule_version}"
                    )
            existing_intervals.append(rule)
        self._rules: tuple[RuleConfigRecord, ...] = tuple(source_rules)
        self._by_rule_id: dict[str, tuple[RuleConfigRecord, ...]] = {
            rid: tuple(sorted(items, key=lambda item: item.valid_from))
            for rid, items in by_rule_id.items()
        }

    @property
    def rules(self) -> tuple[RuleConfigRecord, ...]:
        return self._rules

    def list_rules(
        self,
        market: Literal["US", "IN", "ALL"] | None = None,
        as_of_utc: datetime | None = None,
    ) -> list[RuleConfigRecord]:
        ts = ensure_utc(as_of_utc) if as_of_utc is not None else None
        matched: list[RuleConfigRecord] = []
        for rule in self._rules:
            if market is not None and market != "ALL" and rule.market not in (market, "ALL"):
                continue
            if ts is not None and not is_valid_at(rule.valid_from, rule.valid_to, ts):
                continue
            matched.append(rule)
        return matched

    def get_rule(
        self,
        rule_id: str,
        *,
        as_of_utc: datetime | None = None,
        rule_version: str | None = None,
    ) -> RuleConfigRecord:
        candidates = self._by_rule_id.get(rule_id)
        if not candidates:
            raise KeyError(f"Unknown forensic rule_id: {rule_id}")
        if rule_version is not None:
            for rule in candidates:
                if rule.rule_version == rule_version:
                    return rule
            raise KeyError(f"Unknown forensic rule version: {rule_id}@{rule_version}")
        if as_of_utc is not None:
            ts = ensure_utc(as_of_utc)
            for rule in candidates:
                if is_valid_at(rule.valid_from, rule.valid_to, ts):
                    return rule
            raise KeyError(f"No active rule version for {rule_id} at {ts.isoformat()}")
        return candidates[-1]

    def get_parameter(
        self,
        rule_id: str,
        param_key: str,
        *,
        as_of_utc: datetime | None = None,
        rule_version: str | None = None,
        default: Any = None,
    ) -> Any:
        rule = self.get_rule(rule_id, as_of_utc=as_of_utc, rule_version=rule_version)
        return rule.parameters.get(param_key, default)

    def with_overrides(self, overrides: Mapping[str, Mapping[str, Any]]) -> "ForensicRuleRegistry":
        updated: list[RuleConfigRecord] = []
        for rule in self._rules:
            patch = overrides.get(rule.rule_id)
            if not patch:
                updated.append(rule)
                continue
            merged_params = dict(rule.parameters)
            if "parameters" in patch and isinstance(patch["parameters"], Mapping):
                merged_params.update(patch["parameters"])
            else:
                for key, val in patch.items():
                    if key not in {"threshold_value", "severity_level", "metric_unit", "description"}:
                        merged_params[key] = val
            threshold = patch.get("threshold_value", rule.threshold_value)
            threshold_dec = Decimal(str(threshold)) if threshold is not None else None
            updated.append(
                rule.model_copy(
                    update={
                        "threshold_value": threshold_dec,
                        "severity_level": patch.get("severity_level", rule.severity_level),
                        "metric_unit": patch.get("metric_unit", rule.metric_unit),
                        "description": patch.get("description", rule.description),
                        "parameters": merged_params,
                    }
                )
            )
        return ForensicRuleRegistry(updated)

    def evaluate_numeric_rule(
        self,
        rule_id: str,
        metric_value: Decimal | float | None,
        *,
        threshold_override: Decimal | float | None = None,
        comparator: Literal["ge", "gt", "le", "lt"] = "ge",
        as_of_utc: datetime | None = None,
        rule_version: str | None = None,
        indeterminate_reason: str | None = None,
    ) -> ThresholdEvaluation:
        rule = self.get_rule(rule_id, as_of_utc=as_of_utc, rule_version=rule_version)
        raw_threshold = threshold_override if threshold_override is not None else rule.threshold_value
        threshold_dec = (
            Decimal(str(raw_threshold)).quantize(_SCORE_QUANT, rounding=ROUND_HALF_UP)
            if raw_threshold is not None
            else None
        )

        if metric_value is None:
            return ThresholdEvaluation(
                flag_status="INDETERMINATE",
                severity_level="LOW",
                severity_score=Decimal("0.000000"),
                metric_value=None,
                threshold_value=threshold_dec,
                metric_unit=rule.metric_unit,
                reason=indeterminate_reason or "Required numeric metric unavailable.",
            )

        metric_dec = Decimal(str(metric_value)).quantize(_SCORE_QUANT, rounding=ROUND_HALF_UP)
        if threshold_dec is None:
            return ThresholdEvaluation(
                flag_status="ACTIVE",
                severity_level=rule.severity_level,
                severity_score=_severity_level_to_score(rule.severity_level),
                metric_value=metric_dec,
                threshold_value=None,
                metric_unit=rule.metric_unit,
                reason="Categorical or threshold-free metric recorded.",
            )

        triggered = _compare_decimal(metric_dec, threshold_dec, comparator)
        if not triggered:
            return ThresholdEvaluation(
                flag_status="CLEARED",
                severity_level="LOW",
                severity_score=Decimal("0.000000"),
                metric_value=metric_dec,
                threshold_value=threshold_dec,
                metric_unit=rule.metric_unit,
                reason=f"Metric {metric_dec} did not breach threshold {threshold_dec}.",
            )

        base_score = _severity_level_to_score(rule.severity_level)
        if threshold_dec != Decimal("0"):
            ratio = abs(metric_dec / threshold_dec)
            scaled = min(
                Decimal("100.000000"),
                max(base_score, (base_score * ratio).quantize(_SCORE_QUANT, rounding=ROUND_HALF_UP)),
            )
        else:
            scaled = base_score

        return ThresholdEvaluation(
            flag_status="ACTIVE",
            severity_level=rule.severity_level,
            severity_score=scaled,
            metric_value=metric_dec,
            threshold_value=threshold_dec,
            metric_unit=rule.metric_unit,
            reason=f"Metric {metric_dec} breached threshold {threshold_dec}.",
        )


def _compare_decimal(
    metric: Decimal,
    threshold: Decimal,
    comparator: Literal["ge", "gt", "le", "lt"],
) -> bool:
    if comparator == "ge":
        return metric >= threshold
    if comparator == "gt":
        return metric > threshold
    if comparator == "le":
        return metric <= threshold
    return metric < threshold


def _severity_level_to_score(level: Step1SeverityLevel) -> Decimal:
    return {
        "LOW": Decimal("25.000000"),
        "MEDIUM": Decimal("50.000000"),
        "HIGH": Decimal("75.000000"),
        "CRITICAL": Decimal("95.000000"),
    }[level]


_DEFAULT_REGISTRY = ForensicRuleRegistry(STEP1_RULE_CATALOG)


def get_default_registry() -> ForensicRuleRegistry:
    return _DEFAULT_REGISTRY


def get_step1_default_rules(
    market: Literal["US", "IN", "ALL"] | None = None,
) -> list[RuleConfigRecord]:
    return _DEFAULT_REGISTRY.list_rules(market=market)


def sync_step1_rule_versions(
    session: Session,
    rules: Sequence[RuleConfigRecord] | None = None,
) -> int:
    target_rules = tuple(rules) if rules is not None else STEP1_RULE_CATALOG
    for rule in target_rules:
        existing = session.execute(
            select(ForensicRuleVersion).where(
                and_(
                    ForensicRuleVersion.rule_id == rule.rule_id,
                    ForensicRuleVersion.rule_version == rule.rule_version,
                )
            )
        ).scalar_one_or_none()
        if existing is not None:
            existing.flag_type = rule.flag_type
            existing.detector_version = rule.detector_version
            existing.market = rule.market
            existing.category = rule.category
            existing.severity = rule.severity_level
            existing.threshold_value = rule.threshold_value
            existing.metric_unit = rule.metric_unit
            existing.description = rule.description
            existing.parameters_json = dict(rule.parameters)
            existing.valid_from = rule.valid_from
            existing.valid_to = rule.valid_to
            existing.is_active = True
        else:
            session.add(
                ForensicRuleVersion(
                    rule_uid=uuid4(),
                    rule_id=rule.rule_id,
                    flag_type=rule.flag_type,
                    rule_version=rule.rule_version,
                    detector_version=rule.detector_version,
                    market=rule.market,
                    category=rule.category,
                    severity=rule.severity_level,
                    threshold_value=rule.threshold_value,
                    metric_unit=rule.metric_unit,
                    description=rule.description,
                    parameters_json=dict(rule.parameters),
                    valid_from=rule.valid_from,
                    valid_to=rule.valid_to,
                    is_active=True,
                )
            )
    session.flush()
    return len(target_rules)


def upsert_step1_forensic_flags(
    session: Session,
    flags: Sequence[Step1ForensicFlag],
    *,
    verified_at_utc: datetime | None = None,
) -> int:
    if not flags:
        return 0
    now_utc = ensure_utc(verified_at_utc) if verified_at_utc is not None else datetime.now(UTC)

    for flag in flags:
        sanitized_evidence = sanitize_evidence_details(flag.evidence)
        raw_ref_candidate = str(sanitized_evidence.get("raw_payload_reference") or flag.source_ref)
        raw_ref = verify_raw_payload_reference(raw_ref_candidate, payload_sha256=flag.payload_sha256)
        source_ref = sanitize_source_ref(flag.source_ref, raw_ref)
        detection_status = _STEP1_TO_PHASE2_DETECTION_STATUS[flag.flag_status]

        stmt = mysql_insert(ForensicFlag).values(
            flag_id=uuid4(),
            entity_id=flag.entity_id,
            filing_id=flag.filing_id,
            flag_type=flag.flag_type,
            market=flag.market,
            exchange=flag.exchange,
            rule_id=flag.rule_id,
            rule_version=flag.rule_version,
            detector_version=flag.detector_version,
            category=flag.category,
            severity=flag.severity_level,
            severity_score=flag.severity_score,
            severity_level=flag.severity_level,
            score=flag.severity_score,
            metric_value=flag.metric_value,
            threshold_value=flag.threshold_value,
            metric_unit=flag.metric_unit,
            filed_at_utc=flag.filed_at_utc,
            source_published_at=flag.source_published_at,
            source_timezone=flag.source_timezone,
            published_at_utc=flag.filed_at_utc,
            next_exec_session_open_utc=flag.next_exec_session_open_utc,
            reporting_period_end=flag.reporting_period_end,
            source_provider=flag.source_provider,
            source_record_id=flag.source_record_id,
            source_ref=source_ref,
            evidence_summary=flag.evidence_summary,
            evidence_json=sanitized_evidence,
            evidence=sanitized_evidence,
            raw_payload_reference=raw_ref,
            payload_sha256=flag.payload_sha256.strip().lower(),
            retrieved_at_utc=now_utc,
            first_detected_at=now_utc,
            last_verified_at=now_utc,
            detection_status=detection_status,
            flag_status=flag.flag_status,
        )
        upsert_stmt = stmt.on_duplicate_key_update(
            filing_id=stmt.inserted.filing_id,
            severity=stmt.inserted.severity,
            severity_score=stmt.inserted.severity_score,
            severity_level=stmt.inserted.severity_level,
            score=stmt.inserted.score,
            metric_value=stmt.inserted.metric_value,
            threshold_value=stmt.inserted.threshold_value,
            metric_unit=stmt.inserted.metric_unit,
            source_ref=stmt.inserted.source_ref,
            evidence_summary=stmt.inserted.evidence_summary,
            evidence_json=stmt.inserted.evidence_json,
            evidence=stmt.inserted.evidence,
            raw_payload_reference=stmt.inserted.raw_payload_reference,
            payload_sha256=stmt.inserted.payload_sha256,
            detector_version=stmt.inserted.detector_version,
            retrieved_at_utc=stmt.inserted.retrieved_at_utc,
            last_verified_at=stmt.inserted.last_verified_at,
            detection_status=stmt.inserted.detection_status,
            flag_status=stmt.inserted.flag_status,
        )
        session.execute(upsert_stmt)
    session.flush()
    return len(flags)


def query_step1_flags_as_of(
    session: Session,
    *,
    entity_id: UUID | None = None,
    as_of_utc: datetime | None = None,
    market: Step1Market | None = None,
    flag_type: str | None = None,
    statuses: Sequence[Step1FlagStatus] | None = None,
) -> list[ForensicFlag]:
    stmt = select(ForensicFlag)
    if entity_id is not None:
        stmt = stmt.where(ForensicFlag.entity_id == entity_id)
    if as_of_utc is not None:
        ts = ensure_utc(as_of_utc)
        stmt = stmt.where(ForensicFlag.next_exec_session_open_utc <= ts)
    if market is not None:
        stmt = stmt.where(ForensicFlag.market == market)
    if flag_type is not None:
        stmt = stmt.where(ForensicFlag.flag_type == flag_type)
    if statuses:
        stmt = stmt.where(ForensicFlag.flag_status.in_(tuple(statuses)))
    stmt = stmt.order_by(ForensicFlag.next_exec_session_open_utc.asc(), ForensicFlag.flag_type.asc())
    return list(session.execute(stmt).scalars().all())
