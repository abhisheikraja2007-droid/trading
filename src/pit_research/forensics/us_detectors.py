import hashlib
import math
import re
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from decimal import ROUND_HALF_UP, Decimal
from typing import Any, Literal
from uuid import UUID
from zoneinfo import ZoneInfo

import httpx
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import and_, select
from sqlalchemy.orm import Session

from pit_research.calendars.execution_mapper import map_to_next_exec_session_open_utc
from pit_research.calendars.registry import ExchangeCalendarService, normalize_exchange
from pit_research.config import get_settings
from pit_research.db.models import Entity, Filing, SecurityIdentifier, UniverseMembership
from pit_research.db.temporal import ensure_utc
from pit_research.forensics.rules import get_default_forensic_rules
from pit_research.ingestion.base import RawPayloadStore
from pit_research.ingestion.contracts import EntityTarget, FilingRecord
from pit_research.ingestion.retry import (
    ConfigurableRateLimiter,
    RetryableHttpError,
    RetryConfig,
    request_with_retry,
)
from pit_research.ingestion.sec_edgar import (
    SEC_MAX_RATE_LIMIT_RPS,
    SecEdgarWorker,
    _normalize_cik10,
)
from pit_research.phase2.contracts import (
    ForensicDetectorResult,
    ForensicFlagCandidate,
    ForensicRuleSpec,
)
from pit_research.phase2.repositories import (
    upsert_forensic_flags,
    upsert_forensic_rule_versions,
)
from pit_research.universe.definitions import SANDBOX_48_UNIVERSE_NAME

SEC_COMPANYFACTS_URL = "https://data.sec.gov/api/xbrl/companyfacts/CIK{cik10}.json"
US_EASTERN_TZ = ZoneInfo("America/New_York")
DEFAULT_XBRL_FILED_WALL_TIME = time(17, 30, 0)
FORENSIC_SEC_FORMS: frozenset[str] = frozenset(
    {
        "10-K",
        "10-K/A",
        "10-Q",
        "10-Q/A",
        "NT 10-K",
        "NT 10-K/A",
        "NT 10-Q",
        "NT 10-Q/A",
        "8-K",
        "8-K/A",
        "4",
        "4/A",
        "25",
        "25/A",
        "25-NSE",
        "25-NSE/A",
    }
)

NET_INCOME_CONCEPTS: tuple[str, ...] = ("NetIncomeLoss", "ProfitLoss")
OCF_CONCEPTS: tuple[str, ...] = (
    "NetCashProvidedByUsedInOperatingActivities",
    "NetCashProvidedByUsedInOperatingActivitiesContinuingOperations",
)
ASSETS_CONCEPTS: tuple[str, ...] = ("Assets",)
RECEIVABLES_CONCEPTS: tuple[str, ...] = (
    "AccountsReceivableNetCurrent",
    "AccountsReceivableNet",
    "ReceivablesNetCurrent",
)
DEBT_CONCEPTS: tuple[str, ...] = (
    "LongTermDebtNoncurrent",
    "LongTermDebt",
    "LongTermDebtAndCapitalLeaseObligations",
    "DebtAndCapitalLeaseObligations",
)
REVENUE_CONCEPTS: tuple[str, ...] = (
    "Revenues",
    "RevenueFromContractWithCustomerExcludingAssessedTax",
    "SalesRevenueNet",
)


class UsFilingInput(BaseModel):
    model_config = ConfigDict(frozen=True)

    entity_id: UUID
    filing_id: UUID | None = None
    exchange: str
    filing_type: str
    accession_number: str | None = None
    headline: str | None = None
    reporting_period_end: date | None = None
    source_published_at: datetime
    source_timezone: str = "America/New_York"
    published_at_utc: datetime
    next_exec_session_open_utc: datetime
    source_provider: str = "sec_edgar"
    source_record_id: str
    raw_payload_reference: str
    payload_sha256: str
    retrieved_at_utc: datetime
    document_metadata: dict[str, Any] = Field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class XbrlFactPoint:
    concept: str
    concept_rank: int
    start_date: date | None
    end_date: date
    filed_date: date
    published_at_utc: datetime
    val: float
    accn: str
    form: str
    fp: str


def _quantize_score(value: float | Decimal) -> Decimal:
    dec = value if isinstance(value, Decimal) else Decimal(str(value))
    max_val = Decimal("999999.999999")
    min_val = Decimal("-999999.999999")
    if dec > max_val:
        dec = max_val
    elif dec < min_val:
        dec = min_val
    return dec.quantize(Decimal("0.000001"), rounding=ROUND_HALF_UP)


def _sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _parse_iso_date(raw_val: Any) -> date | None:
    if not isinstance(raw_val, str):
        return None
    cleaned = raw_val.strip()
    if len(cleaned) < 10:
        return None
    try:
        return date.fromisoformat(cleaned[:10])
    except ValueError:
        return None


def _extract_sec_items(document_metadata: dict[str, Any] | None) -> set[str]:
    if not document_metadata:
        return set()
    raw_items = document_metadata.get("items")
    tokens: set[str] = set()
    if isinstance(raw_items, (list, tuple, set)):
        for item in raw_items:
            text = str(item or "").strip()
            if not text:
                continue
            tokens.add(text.lower())
            for code in re.findall(r"\b\d+\.\d+\b", text):
                tokens.add(code)
    elif isinstance(raw_items, str):
        for part in re.split(r"[,;]+", raw_items):
            cleaned = part.strip()
            if not cleaned:
                continue
            tokens.add(cleaned.lower())
            for code in re.findall(r"\b\d+\.\d+\b", cleaned):
                tokens.add(code)
    return tokens


def _filing_text_blob(filing: UsFilingInput) -> str:
    parts: list[str] = []
    if filing.headline:
        parts.append(filing.headline)
    meta = filing.document_metadata
    for key in ("primary_doc_description", "description", "notes", "core_type"):
        val = meta.get(key)
        if isinstance(val, str) and val.strip():
            parts.append(val.strip())
    return " ".join(parts).lower()


def _filing_record_to_input(
    rec: FilingRecord,
    existing_filing_id: UUID | None = None,
) -> UsFilingInput:
    return UsFilingInput(
        entity_id=rec.entity_id,
        filing_id=existing_filing_id,
        exchange=rec.exchange,
        filing_type=rec.filing_type,
        accession_number=rec.accession_number,
        headline=rec.headline,
        reporting_period_end=rec.reporting_period_end,
        source_published_at=ensure_utc(rec.source_published_at),
        source_timezone=rec.source_timezone,
        published_at_utc=ensure_utc(rec.published_at_utc),
        next_exec_session_open_utc=ensure_utc(rec.next_exec_session_open_utc),
        source_provider=rec.source_provider,
        source_record_id=rec.source_record_id,
        raw_payload_reference=rec.raw_payload_reference,
        payload_sha256=rec.payload_sha256,
        retrieved_at_utc=ensure_utc(rec.retrieved_at),
        document_metadata=dict(rec.document_metadata or {}),
    )


def filing_orm_to_input(row: Filing) -> UsFilingInput:
    return UsFilingInput(
        entity_id=row.entity_id,
        filing_id=row.filing_id,
        exchange=row.exchange,
        filing_type=row.filing_type,
        accession_number=row.accession_number,
        headline=row.headline,
        reporting_period_end=row.reporting_period_end,
        source_published_at=ensure_utc(row.source_published_at),
        source_timezone=row.source_timezone,
        published_at_utc=ensure_utc(row.published_at_utc),
        next_exec_session_open_utc=ensure_utc(row.next_exec_session_open_utc),
        source_provider=row.source_provider,
        source_record_id=row.source_record_id,
        raw_payload_reference=row.raw_payload_reference,
        payload_sha256=row.payload_sha256,
        retrieved_at_utc=ensure_utc(row.retrieved_at),
        document_metadata=dict(row.document_metadata or {}),
    )


def _safe_map_exec_open(
    published_at_utc: datetime,
    exchange: str,
    db_session: Session | None = None,
) -> datetime:
    pub_utc = ensure_utc(published_at_utc)
    try:
        return map_to_next_exec_session_open_utc(
            published_at_utc=pub_utc,
            exchange=exchange,
            db_session=db_session,
        )
    except LookupError:
        return pub_utc


def _resolve_active_rule(
    rules: Sequence[ForensicRuleSpec],
    rule_id: str,
    cutoff_utc: datetime,
) -> ForensicRuleSpec | None:
    for rule in rules:
        if (
            rule.rule_id == rule_id
            and rule.market in ("US", "ALL")
            and ensure_utc(rule.valid_from) <= cutoff_utc < ensure_utc(rule.valid_to)
        ):
            return rule
    return None


def detect_late_filings(
    target: EntityTarget,
    filings: Sequence[UsFilingInput],
    rule: ForensicRuleSpec,
    as_of_utc: datetime,
) -> list[ForensicFlagCandidate]:
    cutoff_utc = ensure_utc(as_of_utc)
    nt_forms = {str(f).strip().upper() for f in rule.parameters.get("nt_forms", ["NT 10-K", "NT 10-Q"])}
    raw_thresholds = rule.parameters.get("lag_thresholds_days", {"10-K": 90, "10-Q": 45})
    lag_thresholds = {str(k).strip().upper(): int(v) for k, v in raw_thresholds.items()}
    candidates: list[ForensicFlagCandidate] = []

    for filing in filings:
        pub_utc = ensure_utc(filing.published_at_utc)
        if pub_utc > cutoff_utc:
            continue
        form = filing.filing_type.strip().upper()
        is_nt_form = form in nt_forms or form.startswith("NT ")
        lag_days: int | None = None
        if filing.reporting_period_end is not None:
            lag_days = (pub_utc.date() - filing.reporting_period_end).days

        trigger_reason: str | None = None
        threshold_used: int | None = None
        if is_nt_form:
            trigger_reason = "NT_FORM"
        elif form in lag_thresholds and lag_days is not None:
            threshold_used = lag_thresholds[form]
            if lag_days > threshold_used:
                trigger_reason = "STATUTORY_LAG"

        if trigger_reason is None:
            continue

        score_val = Decimal("1.000000") if lag_days is None or lag_days <= 0 else _quantize_score(lag_days)
        summary = (
            f"SEC {form} late-filing notification ({filing.accession_number or filing.source_record_id})"
            if trigger_reason == "NT_FORM"
            else (
                f"SEC {form} statutory reporting lag {lag_days}d exceeds {threshold_used}d "
                f"(period end {filing.reporting_period_end})"
            )
        )
        candidates.append(
            ForensicFlagCandidate(
                entity_id=target.entity_id,
                filing_id=filing.filing_id,
                market="US",
                exchange=filing.exchange,
                rule_id=rule.rule_id,
                rule_version=rule.rule_version,
                category=rule.category,
                severity=rule.severity,
                score=score_val,
                source_published_at=filing.source_published_at,
                source_timezone=filing.source_timezone,
                published_at_utc=pub_utc,
                next_exec_session_open_utc=ensure_utc(filing.next_exec_session_open_utc),
                reporting_period_end=filing.reporting_period_end,
                source_provider=filing.source_provider,
                source_record_id=filing.source_record_id[:192],
                evidence_summary=summary,
                evidence_json={
                    "trigger_reason": trigger_reason,
                    "form": form,
                    "accession_number": filing.accession_number,
                    "reporting_period_end": (
                        filing.reporting_period_end.isoformat() if filing.reporting_period_end else None
                    ),
                    "published_date_utc": pub_utc.date().isoformat(),
                    "lag_days": lag_days,
                    "threshold_days": threshold_used,
                },
                raw_payload_reference=filing.raw_payload_reference,
                payload_sha256=filing.payload_sha256,
                retrieved_at_utc=filing.retrieved_at_utc,
                detection_status="TRIGGERED",
            )
        )
    return candidates


def detect_restatement_filings(
    target: EntityTarget,
    filings: Sequence[UsFilingInput],
    rule: ForensicRuleSpec,
    as_of_utc: datetime,
) -> list[ForensicFlagCandidate]:
    cutoff_utc = ensure_utc(as_of_utc)
    item_codes = {str(x).strip().lower() for x in rule.parameters.get("item_codes", ["4.02"])}
    amendment_forms = {str(x).strip().upper() for x in rule.parameters.get("amendment_forms", ["10-K/A", "10-Q/A"])}
    keywords = tuple(
        str(x).strip().lower()
        for x in rule.parameters.get(
            "restatement_keywords",
            ["restatement", "restate", "restated", "non-reliance", "nonreliance", "non reliance"],
        )
    )
    candidates: list[ForensicFlagCandidate] = []

    for filing in filings:
        pub_utc = ensure_utc(filing.published_at_utc)
        if pub_utc > cutoff_utc:
            continue
        form = filing.filing_type.strip().upper()
        items = _extract_sec_items(filing.document_metadata)
        blob = _filing_text_blob(filing)
        explicit_flag = bool(filing.document_metadata.get("is_restatement"))
        matched_items = sorted(items & item_codes)
        matched_keywords = sorted(kw for kw in keywords if kw in blob)
        item_restatement = any("restat" in item or "non-reliance" in item for item in items)

        trigger_reason: str | None = None
        if form in ("8-K", "8-K/A") and matched_items:
            trigger_reason = "8K_ITEM_4_02"
        elif form in amendment_forms and (explicit_flag or matched_items or item_restatement or matched_keywords):
            trigger_reason = "AMENDMENT_RESTATEMENT"
        elif explicit_flag or (matched_items and form.startswith("8-K")):
            trigger_reason = "RESTATEMENT_METADATA"

        if trigger_reason is None:
            continue

        candidates.append(
            ForensicFlagCandidate(
                entity_id=target.entity_id,
                filing_id=filing.filing_id,
                market="US",
                exchange=filing.exchange,
                rule_id=rule.rule_id,
                rule_version=rule.rule_version,
                category=rule.category,
                severity=rule.severity,
                score=Decimal("1.000000"),
                source_published_at=filing.source_published_at,
                source_timezone=filing.source_timezone,
                published_at_utc=pub_utc,
                next_exec_session_open_utc=ensure_utc(filing.next_exec_session_open_utc),
                reporting_period_end=filing.reporting_period_end,
                source_provider=filing.source_provider,
                source_record_id=filing.source_record_id[:192],
                evidence_summary=(
                    f"SEC {form} restatement/non-reliance signal ({trigger_reason}) "
                    f"in {filing.accession_number or filing.source_record_id}"
                ),
                evidence_json={
                    "trigger_reason": trigger_reason,
                    "form": form,
                    "accession_number": filing.accession_number,
                    "matched_items": matched_items,
                    "matched_keywords": matched_keywords,
                    "all_items": sorted(items),
                },
                raw_payload_reference=filing.raw_payload_reference,
                payload_sha256=filing.payload_sha256,
                retrieved_at_utc=filing.retrieved_at_utc,
                detection_status="TRIGGERED",
            )
        )
    return candidates


def detect_auditor_change_filings(
    target: EntityTarget,
    filings: Sequence[UsFilingInput],
    rule: ForensicRuleSpec,
    as_of_utc: datetime,
) -> list[ForensicFlagCandidate]:
    cutoff_utc = ensure_utc(as_of_utc)
    item_codes = {str(x).strip().lower() for x in rule.parameters.get("item_codes", ["4.01"])}
    candidates: list[ForensicFlagCandidate] = []

    for filing in filings:
        pub_utc = ensure_utc(filing.published_at_utc)
        if pub_utc > cutoff_utc:
            continue
        form = filing.filing_type.strip().upper()
        if form not in ("8-K", "8-K/A"):
            continue
        items = _extract_sec_items(filing.document_metadata)
        matched_items = sorted(items & item_codes)
        if not matched_items:
            continue
        candidates.append(
            ForensicFlagCandidate(
                entity_id=target.entity_id,
                filing_id=filing.filing_id,
                market="US",
                exchange=filing.exchange,
                rule_id=rule.rule_id,
                rule_version=rule.rule_version,
                category=rule.category,
                severity=rule.severity,
                score=Decimal("1.000000"),
                source_published_at=filing.source_published_at,
                source_timezone=filing.source_timezone,
                published_at_utc=pub_utc,
                next_exec_session_open_utc=ensure_utc(filing.next_exec_session_open_utc),
                reporting_period_end=filing.reporting_period_end,
                source_provider=filing.source_provider,
                source_record_id=filing.source_record_id[:192],
                evidence_summary=(
                    f"SEC {form} Item 4.01 auditor change disclosure "
                    f"({filing.accession_number or filing.source_record_id})"
                ),
                evidence_json={
                    "trigger_reason": "8K_ITEM_4_01",
                    "form": form,
                    "accession_number": filing.accession_number,
                    "matched_items": matched_items,
                    "all_items": sorted(items),
                },
                raw_payload_reference=filing.raw_payload_reference,
                payload_sha256=filing.payload_sha256,
                retrieved_at_utc=filing.retrieved_at_utc,
                detection_status="TRIGGERED",
            )
        )
    return candidates


def detect_delisting_going_concern_filings(
    target: EntityTarget,
    filings: Sequence[UsFilingInput],
    rule: ForensicRuleSpec,
    as_of_utc: datetime,
) -> list[ForensicFlagCandidate]:
    cutoff_utc = ensure_utc(as_of_utc)
    delisting_forms = {
        str(x).strip().upper()
        for x in rule.parameters.get("delisting_forms", ["25", "25/A", "25-NSE", "25-NSE/A"])
    }
    item_codes = {str(x).strip().lower() for x in rule.parameters.get("item_codes", ["3.01"])}
    keywords = tuple(
        str(x).strip().lower()
        for x in rule.parameters.get("going_concern_keywords", ["going concern", "substantial doubt"])
    )
    candidates: list[ForensicFlagCandidate] = []

    for filing in filings:
        pub_utc = ensure_utc(filing.published_at_utc)
        if pub_utc > cutoff_utc:
            continue
        form = filing.filing_type.strip().upper()
        items = _extract_sec_items(filing.document_metadata)
        blob = _filing_text_blob(filing)
        matched_items = sorted(items & item_codes)
        matched_keywords = sorted(kw for kw in keywords if kw in blob)
        explicit_gc = bool(filing.document_metadata.get("going_concern"))

        trigger_reason: str | None = None
        if form in delisting_forms:
            trigger_reason = "DELISTING_FORM_25"
        elif form in ("8-K", "8-K/A") and matched_items:
            trigger_reason = "8K_ITEM_3_01"
        elif explicit_gc or matched_keywords:
            trigger_reason = "GOING_CONCERN"

        if trigger_reason is None:
            continue

        candidates.append(
            ForensicFlagCandidate(
                entity_id=target.entity_id,
                filing_id=filing.filing_id,
                market="US",
                exchange=filing.exchange,
                rule_id=rule.rule_id,
                rule_version=rule.rule_version,
                category=rule.category,
                severity=rule.severity,
                score=Decimal("1.000000"),
                source_published_at=filing.source_published_at,
                source_timezone=filing.source_timezone,
                published_at_utc=pub_utc,
                next_exec_session_open_utc=ensure_utc(filing.next_exec_session_open_utc),
                reporting_period_end=filing.reporting_period_end,
                source_provider=filing.source_provider,
                source_record_id=filing.source_record_id[:192],
                evidence_summary=(
                    f"SEC {form} delisting/going-concern signal ({trigger_reason}) "
                    f"in {filing.accession_number or filing.source_record_id}"
                ),
                evidence_json={
                    "trigger_reason": trigger_reason,
                    "form": form,
                    "accession_number": filing.accession_number,
                    "matched_items": matched_items,
                    "matched_keywords": matched_keywords,
                },
                raw_payload_reference=filing.raw_payload_reference,
                payload_sha256=filing.payload_sha256,
                retrieved_at_utc=filing.retrieved_at_utc,
                detection_status="TRIGGERED",
            )
        )
    return candidates


def detect_form4_cluster(
    target: EntityTarget,
    filings: Sequence[UsFilingInput],
    rule: ForensicRuleSpec,
    as_of_utc: datetime,
) -> list[ForensicFlagCandidate]:
    cutoff_utc = ensure_utc(as_of_utc)
    min_filings = int(rule.parameters.get("min_filings", 3))
    window_days = int(rule.parameters.get("window_days", 30))
    form4_filings = sorted(
        (
            f
            for f in filings
            if f.filing_type.strip().upper() in ("4", "4/A") and ensure_utc(f.published_at_utc) <= cutoff_utc
        ),
        key=lambda f: (ensure_utc(f.published_at_utc), f.source_record_id),
    )

    candidates: list[ForensicFlagCandidate] = []
    window_delta = timedelta(days=window_days)
    last_triggered_at: datetime | None = None

    for idx, filing in enumerate(form4_filings):
        pub_utc = ensure_utc(filing.published_at_utc)
        window_start = pub_utc - window_delta
        cluster_records: list[UsFilingInput] = []
        seen_ids: set[str] = set()
        for prev in form4_filings[: idx + 1]:
            prev_pub = ensure_utc(prev.published_at_utc)
            if window_start <= prev_pub <= pub_utc:
                dedup_key = prev.accession_number or prev.source_record_id
                if dedup_key not in seen_ids:
                    seen_ids.add(dedup_key)
                    cluster_records.append(prev)
        cluster_count = len(cluster_records)
        if cluster_count < min_filings:
            continue
        if last_triggered_at is not None and (pub_utc - last_triggered_at) <= window_delta:
            continue

        last_triggered_at = pub_utc
        candidates.append(
            ForensicFlagCandidate(
                entity_id=target.entity_id,
                filing_id=filing.filing_id,
                market="US",
                exchange=filing.exchange,
                rule_id=rule.rule_id,
                rule_version=rule.rule_version,
                category=rule.category,
                severity=rule.severity,
                score=_quantize_score(cluster_count),
                source_published_at=filing.source_published_at,
                source_timezone=filing.source_timezone,
                published_at_utc=pub_utc,
                next_exec_session_open_utc=ensure_utc(filing.next_exec_session_open_utc),
                reporting_period_end=filing.reporting_period_end,
                source_provider=filing.source_provider,
                source_record_id=f"{filing.source_record_id}:form4_cluster"[:192],
                evidence_summary=(
                    f"Form 4 cluster: {cluster_count} insider filings within trailing {window_days} days "
                    f"ending {pub_utc.date().isoformat()}"
                ),
                evidence_json={
                    "window_days": window_days,
                    "min_filings": min_filings,
                    "filing_count": cluster_count,
                    "trigger_accession": filing.accession_number,
                    "cluster_accessions": [
                        c.accession_number or c.source_record_id for c in cluster_records
                    ],
                },
                raw_payload_reference=filing.raw_payload_reference,
                payload_sha256=filing.payload_sha256,
                retrieved_at_utc=filing.retrieved_at_utc,
                detection_status="TRIGGERED",
            )
        )
    return candidates


def _extract_us_gaap_usd_facts(
    payload: dict[str, Any],
    concepts: Sequence[str],
    cutoff_utc: datetime,
    cal_first_date: date,
    accn_published_map: dict[str, datetime] | None = None,
) -> list[XbrlFactPoint]:
    facts_root = payload.get("facts")
    if not isinstance(facts_root, dict):
        return []
    us_gaap = facts_root.get("us-gaap")
    if not isinstance(us_gaap, dict):
        return []

    out: list[XbrlFactPoint] = []
    for rank, concept in enumerate(concepts):
        concept_obj = us_gaap.get(concept)
        if not isinstance(concept_obj, dict):
            continue
        units = concept_obj.get("units")
        if not isinstance(units, dict):
            continue
        usd_rows = units.get("USD")
        if not isinstance(usd_rows, list):
            continue
        for item in usd_rows:
            if not isinstance(item, dict):
                continue
            filed_date = _parse_iso_date(item.get("filed"))
            if filed_date is None or filed_date < cal_first_date:
                continue
            end_date = _parse_iso_date(item.get("end"))
            if end_date is None:
                continue
            raw_val = item.get("val")
            if raw_val is None or isinstance(raw_val, bool):
                continue
            try:
                num_val = float(raw_val)
            except (TypeError, ValueError):
                continue
            if not math.isfinite(num_val):
                continue

            accn = str(item.get("accn") or "").strip()
            pub_utc: datetime | None = None
            if accn and accn_published_map and accn in accn_published_map:
                mapped_ts = ensure_utc(accn_published_map[accn])
                if mapped_ts.astimezone(US_EASTERN_TZ).date() == filed_date:
                    pub_utc = mapped_ts
            if pub_utc is None:
                pub_utc = datetime.combine(filed_date, DEFAULT_XBRL_FILED_WALL_TIME, tzinfo=US_EASTERN_TZ).astimezone(
                    UTC
                )
            if pub_utc > cutoff_utc:
                continue

            out.append(
                XbrlFactPoint(
                    concept=concept,
                    concept_rank=rank,
                    start_date=_parse_iso_date(item.get("start")),
                    end_date=end_date,
                    filed_date=filed_date,
                    published_at_utc=pub_utc,
                    val=num_val,
                    accn=accn,
                    form=str(item.get("form") or "").strip().upper(),
                    fp=str(item.get("fp") or "").strip().upper(),
                )
            )
    return out


def _is_annual_fact(fact: XbrlFactPoint) -> bool:
    if fact.fp == "FY":
        return True
    if fact.start_date is not None:
        return (fact.end_date - fact.start_date).days >= 300
    return fact.form in ("10-K", "10-K/A")


def _pick_instant_fact(
    facts: Sequence[XbrlFactPoint],
    target_end: date,
    anchor_pub_utc: datetime,
    anchor_accn: str,
) -> XbrlFactPoint | None:
    eligible = [
        f for f in facts if f.end_date == target_end and f.published_at_utc <= anchor_pub_utc
    ]
    if not eligible:
        return None
    eligible.sort(
        key=lambda f: (
            0 if (anchor_accn and f.accn == anchor_accn) else 1,
            f.concept_rank,
            -f.published_at_utc.timestamp(),
        )
    )
    return eligible[0]


def _pick_prior_instant_fact(
    facts: Sequence[XbrlFactPoint],
    current_end: date,
    anchor_pub_utc: datetime,
) -> XbrlFactPoint | None:
    min_prior_end = current_end - timedelta(days=430)
    eligible = [
        f
        for f in facts
        if min_prior_end <= f.end_date < current_end and f.published_at_utc <= anchor_pub_utc
    ]
    if not eligible:
        return None
    eligible.sort(
        key=lambda f: (
            f.end_date,
            -f.concept_rank,
            f.published_at_utc,
        ),
        reverse=True,
    )
    return eligible[0]


def _pick_matching_duration_fact(
    facts: Sequence[XbrlFactPoint],
    target_start: date | None,
    target_end: date,
    anchor_pub_utc: datetime,
    anchor_accn: str,
) -> XbrlFactPoint | None:
    eligible = [
        f
        for f in facts
        if f.end_date == target_end
        and f.published_at_utc <= anchor_pub_utc
        and (target_start is None or f.start_date is None or f.start_date == target_start)
    ]
    if not eligible:
        return None
    eligible.sort(
        key=lambda f: (
            0 if (anchor_accn and f.accn == anchor_accn) else 1,
            0 if (target_start is not None and f.start_date == target_start) else 1,
            f.concept_rank,
            -f.published_at_utc.timestamp(),
        )
    )
    return eligible[0]


def _pick_prior_duration_fact(
    facts: Sequence[XbrlFactPoint],
    current_end: date,
    anchor_pub_utc: datetime,
    prefer_annual: bool,
) -> XbrlFactPoint | None:
    min_prior_end = current_end - timedelta(days=430)
    eligible = [
        f
        for f in facts
        if min_prior_end <= f.end_date < current_end
        and f.published_at_utc <= anchor_pub_utc
        and (not prefer_annual or _is_annual_fact(f))
    ]
    if not eligible:
        return None
    eligible.sort(
        key=lambda f: (
            f.end_date,
            -f.concept_rank,
            f.published_at_utc,
        ),
        reverse=True,
    )
    return eligible[0]


def _build_indeterminate_xbrl_candidate(
    target: EntityTarget,
    cik10: str,
    rule: ForensicRuleSpec,
    cutoff_utc: datetime,
    raw_payload_reference: str,
    payload_sha256: str,
    retrieved_at_utc: datetime,
    reason: str,
    missing_concepts: list[str] | None = None,
    db_session: Session | None = None,
) -> ForensicFlagCandidate:
    next_open = _safe_map_exec_open(cutoff_utc, target.exchange, db_session=db_session)
    return ForensicFlagCandidate(
        entity_id=target.entity_id,
        filing_id=None,
        market="US",
        exchange=target.exchange,
        rule_id=rule.rule_id,
        rule_version=rule.rule_version,
        category=rule.category,
        severity=rule.severity,
        score=None,
        source_published_at=cutoff_utc,
        source_timezone="America/New_York",
        published_at_utc=cutoff_utc,
        next_exec_session_open_utc=next_open,
        reporting_period_end=None,
        source_provider="sec_edgar",
        source_record_id=f"{cik10}:xbrl:indeterminate"[:192],
        evidence_summary=f"INDETERMINATE_MISSING_DATA for {target.ticker} ({cik10}): {reason}",
        evidence_json={
            "cik": cik10,
            "reason": reason,
            "missing_concepts": missing_concepts or [],
        },
        raw_payload_reference=raw_payload_reference,
        payload_sha256=payload_sha256,
        retrieved_at_utc=ensure_utc(retrieved_at_utc),
        detection_status="INDETERMINATE_MISSING_DATA",
    )


def detect_xbrl_beneish_accruals(
    target: EntityTarget,
    companyfacts_payload: dict[str, Any],
    rule: ForensicRuleSpec,
    as_of_utc: datetime,
    raw_payload_reference: str,
    payload_sha256: str,
    retrieved_at_utc: datetime,
    accn_published_map: dict[str, datetime] | None = None,
    db_session: Session | None = None,
) -> tuple[list[ForensicFlagCandidate], list[str]]:
    cutoff_utc = ensure_utc(as_of_utc)
    cik10 = _normalize_cik10(target.cik) if target.cik else "0000000000"
    cal_first_date, _ = ExchangeCalendarService().get_calendar_bounds(normalize_exchange(target.exchange))

    ni_facts = _extract_us_gaap_usd_facts(
        companyfacts_payload, NET_INCOME_CONCEPTS, cutoff_utc, cal_first_date, accn_published_map
    )
    ocf_facts = _extract_us_gaap_usd_facts(
        companyfacts_payload, OCF_CONCEPTS, cutoff_utc, cal_first_date, accn_published_map
    )
    asset_facts = _extract_us_gaap_usd_facts(
        companyfacts_payload, ASSETS_CONCEPTS, cutoff_utc, cal_first_date, accn_published_map
    )
    ar_facts = _extract_us_gaap_usd_facts(
        companyfacts_payload, RECEIVABLES_CONCEPTS, cutoff_utc, cal_first_date, accn_published_map
    )
    debt_facts = _extract_us_gaap_usd_facts(
        companyfacts_payload, DEBT_CONCEPTS, cutoff_utc, cal_first_date, accn_published_map
    )
    rev_facts = _extract_us_gaap_usd_facts(
        companyfacts_payload, REVENUE_CONCEPTS, cutoff_utc, cal_first_date, accn_published_map
    )

    missing_concepts: list[str] = []
    if not ni_facts:
        missing_concepts.append("NetIncomeLoss")
    if not ocf_facts:
        missing_concepts.append("NetCashProvidedByUsedInOperatingActivities")
    if not asset_facts:
        missing_concepts.append("Assets")

    if missing_concepts:
        indet = _build_indeterminate_xbrl_candidate(
            target=target,
            cik10=cik10,
            rule=rule,
            cutoff_utc=cutoff_utc,
            raw_payload_reference=raw_payload_reference,
            payload_sha256=payload_sha256,
            retrieved_at_utc=retrieved_at_utc,
            reason="Missing required XBRL facts with valid filed dates as of cutoff",
            missing_concepts=missing_concepts,
            db_session=db_session,
        )
        return [indet], []

    accruals_threshold = float(rule.parameters.get("accruals_threshold", 0.10))
    lev_jump_threshold = float(rule.parameters.get("leverage_jump_threshold", 0.15))
    dsri_threshold = float(rule.parameters.get("dsri_threshold", 1.465))
    ar_assets_threshold = float(rule.parameters.get("ar_assets_jump_threshold", 0.05))

    annual_ni = [f for f in ni_facts if _is_annual_fact(f)]
    base_ni = annual_ni if annual_ni else ni_facts
    ordered_ni = sorted(base_ni, key=lambda f: (f.published_at_utc, f.end_date, f.accn, f.concept_rank))

    dedup_period_ni: dict[tuple[date, str], XbrlFactPoint] = {}
    for ni in ordered_ni:
        key = (ni.end_date, ni.accn or ni.filed_date.isoformat())
        existing = dedup_period_ni.get(key)
        if existing is None or ni.concept_rank < existing.concept_rank:
            dedup_period_ni[key] = ni

    candidates: list[ForensicFlagCandidate] = []
    issues: list[str] = []
    computable_periods = 0

    for ni in sorted(dedup_period_ni.values(), key=lambda f: (f.published_at_utc, f.end_date)):
        anchor_pub = ni.published_at_utc
        ocf = _pick_matching_duration_fact(ocf_facts, ni.start_date, ni.end_date, anchor_pub, ni.accn)
        assets_cur = _pick_instant_fact(asset_facts, ni.end_date, anchor_pub, ni.accn)
        if ocf is None or assets_cur is None:
            continue

        assets_prev = _pick_prior_instant_fact(asset_facts, ni.end_date, anchor_pub)
        avg_assets = (
            (assets_cur.val + assets_prev.val) / 2.0
            if (assets_prev is not None and assets_prev.val > 0.0)
            else assets_cur.val
        )
        if avg_assets <= 0.0:
            continue

        computable_periods += 1
        total_accruals = (ni.val - ocf.val) / avg_assets
        triggered_components: list[str] = []
        if total_accruals > accruals_threshold:
            triggered_components.append("TOTAL_ACCRUALS")

        lev_cur: float | None = None
        lev_prev: float | None = None
        lev_jump: float | None = None
        if assets_cur.val > 0.0 and assets_prev is not None and assets_prev.val > 0.0:
            debt_cur = _pick_instant_fact(debt_facts, ni.end_date, anchor_pub, ni.accn)
            debt_prev = _pick_instant_fact(debt_facts, assets_prev.end_date, anchor_pub, "")
            if debt_cur is not None and debt_prev is not None:
                lev_cur = debt_cur.val / assets_cur.val
                lev_prev = debt_prev.val / assets_prev.val
                lev_jump = lev_cur - lev_prev
                if lev_jump > lev_jump_threshold:
                    triggered_components.append("LEVERAGE_JUMP")

        dsri: float | None = None
        ar_assets_jump: float | None = None
        ar_cur = _pick_instant_fact(ar_facts, ni.end_date, anchor_pub, ni.accn)
        if ar_cur is not None and assets_prev is not None and assets_prev.val > 0.0 and assets_cur.val > 0.0:
            ar_prev = _pick_instant_fact(ar_facts, assets_prev.end_date, anchor_pub, "")
            if ar_prev is not None:
                ar_assets_jump = (ar_cur.val / assets_cur.val) - (ar_prev.val / assets_prev.val)
                if ar_assets_jump > ar_assets_threshold:
                    triggered_components.append("RECEIVABLES_ASSETS_JUMP")
                rev_cur = _pick_matching_duration_fact(rev_facts, ni.start_date, ni.end_date, anchor_pub, ni.accn)
                rev_prev = _pick_prior_duration_fact(rev_facts, ni.end_date, anchor_pub, _is_annual_fact(ni))
                if (
                    rev_cur is not None
                    and rev_prev is not None
                    and rev_cur.val > 0.0
                    and rev_prev.val > 0.0
                    and ar_prev.val > 0.0
                ):
                    dsri = (ar_cur.val / rev_cur.val) / (ar_prev.val / rev_prev.val)
                    if dsri > dsri_threshold and "RECEIVABLES_DSRI_JUMP" not in triggered_components:
                        triggered_components.append("RECEIVABLES_DSRI_JUMP")

        if not triggered_components:
            continue

        next_open = _safe_map_exec_open(anchor_pub, target.exchange, db_session=db_session)
        src_rec_id = f"{cik10}:xbrl:{ni.end_date.isoformat()}:{ni.accn or ni.filed_date.isoformat()}"[:192]
        score_driver = total_accruals
        if "TOTAL_ACCRUALS" not in triggered_components:
            if lev_jump is not None and "LEVERAGE_JUMP" in triggered_components:
                score_driver = lev_jump
            elif dsri is not None and "RECEIVABLES_DSRI_JUMP" in triggered_components:
                score_driver = dsri
            elif ar_assets_jump is not None:
                score_driver = ar_assets_jump

        candidates.append(
            ForensicFlagCandidate(
                entity_id=target.entity_id,
                filing_id=None,
                market="US",
                exchange=target.exchange,
                rule_id=rule.rule_id,
                rule_version=rule.rule_version,
                category=rule.category,
                severity=rule.severity,
                score=_quantize_score(score_driver),
                source_published_at=anchor_pub,
                source_timezone="America/New_York",
                published_at_utc=anchor_pub,
                next_exec_session_open_utc=next_open,
                reporting_period_end=ni.end_date,
                source_provider="sec_edgar",
                source_record_id=src_rec_id,
                evidence_summary=(
                    f"SEC XBRL {', '.join(triggered_components)} for {target.ticker} "
                    f"(period end {ni.end_date.isoformat()}, filed {ni.filed_date.isoformat()}, "
                    f"accruals={total_accruals:.4f})"
                ),
                evidence_json={
                    "cik": cik10,
                    "accn": ni.accn,
                    "filed_date": ni.filed_date.isoformat(),
                    "reporting_period_end": ni.end_date.isoformat(),
                    "triggered_components": triggered_components,
                    "total_accruals": round(total_accruals, 6),
                    "net_income": ni.val,
                    "operating_cash_flow": ocf.val,
                    "assets_current": assets_cur.val,
                    "assets_prior": assets_prev.val if assets_prev is not None else None,
                    "avg_assets": avg_assets,
                    "leverage_current": round(lev_cur, 6) if lev_cur is not None else None,
                    "leverage_prior": round(lev_prev, 6) if lev_prev is not None else None,
                    "leverage_jump": round(lev_jump, 6) if lev_jump is not None else None,
                    "dsri": round(dsri, 6) if dsri is not None else None,
                    "ar_assets_jump": round(ar_assets_jump, 6) if ar_assets_jump is not None else None,
                },
                raw_payload_reference=raw_payload_reference,
                payload_sha256=payload_sha256,
                retrieved_at_utc=ensure_utc(retrieved_at_utc),
                detection_status="TRIGGERED",
            )
        )

    if computable_periods == 0:
        indet = _build_indeterminate_xbrl_candidate(
            target=target,
            cik10=cik10,
            rule=rule,
            cutoff_utc=cutoff_utc,
            raw_payload_reference=raw_payload_reference,
            payload_sha256=payload_sha256,
            retrieved_at_utc=retrieved_at_utc,
            reason="No matched period with NetIncomeLoss, OperatingCashFlow, and positive Assets",
            missing_concepts=["MatchedPeriodFacts"],
            db_session=db_session,
        )
        return [indet], issues

    return candidates, issues


class UsForensicWorker:
    worker_name: str = "us_forensic_worker"
    market: Literal["US", "IN"] = "US"

    def __init__(
        self,
        user_agent: str | None = None,
        payload_store: RawPayloadStore | None = None,
        rate_limit_rps: float | None = None,
        timeout_seconds: float | None = None,
        http_client: httpx.Client | None = None,
        retry_config: RetryConfig | None = None,
        db_session: Session | None = None,
        fetch_live_submissions: bool = True,
        fetch_xbrl: bool = True,
    ) -> None:
        settings = get_settings()
        ua = user_agent if user_agent is not None else settings.sec_user_agent
        if not ua or "@" not in ua:
            raise ValueError("SEC EDGAR requires a descriptive User-Agent containing a contact email.")
        rps = rate_limit_rps if rate_limit_rps is not None else settings.sec_rate_limit_rps
        if rps <= 0:
            raise ValueError("rate_limit_rps must be positive.")
        self.user_agent = ua
        self.payload_store = payload_store or RawPayloadStore(settings.raw_payload_dir)
        self.rate_limiter = ConfigurableRateLimiter(
            requests_per_second=min(rps, SEC_MAX_RATE_LIMIT_RPS),
            burst_capacity=1,
        )
        self.timeout_seconds = timeout_seconds if timeout_seconds is not None else settings.http_timeout_seconds
        self.retry_config = retry_config or RetryConfig()
        self._external_client = http_client
        self.db_session = db_session
        self.fetch_live_submissions = fetch_live_submissions
        self.fetch_xbrl = fetch_xbrl
        self.sec_worker = SecEdgarWorker(
            user_agent=self.user_agent,
            payload_store=self.payload_store,
            rate_limit_rps=min(rps, SEC_MAX_RATE_LIMIT_RPS),
            timeout_seconds=self.timeout_seconds,
            processing_version=settings.processing_version,
            http_client=http_client,
            retry_config=self.retry_config,
            fetch_xbrl_summary=False,
            db_session=db_session,
        )

    def _headers(self) -> dict[str, str]:
        return {
            "User-Agent": self.user_agent,
            "Accept": "application/json",
        }

    def _load_db_filings(self, entity_id: UUID, cutoff_utc: datetime) -> list[UsFilingInput]:
        if self.db_session is None:
            return []
        rows = (
            self.db_session.execute(
                select(Filing)
                .where(
                    and_(
                        Filing.entity_id == entity_id,
                        Filing.market == "US",
                        Filing.published_at_utc <= cutoff_utc,
                    )
                )
                .order_by(Filing.published_at_utc.asc())
            )
            .scalars()
            .all()
        )
        return [filing_orm_to_input(row) for row in rows]

    def _fetch_companyfacts(
        self,
        cik10: str,
    ) -> tuple[dict[str, Any] | None, str, str, datetime, str | None]:
        url = SEC_COMPANYFACTS_URL.format(cik10=cik10)
        client = self._external_client or httpx.Client(timeout=self.timeout_seconds)
        close_client = self._external_client is None
        retrieved_at = datetime.now(UTC)
        try:
            resp, _ = request_with_retry(
                client,
                "GET",
                url,
                retry_config=self.retry_config,
                rate_limiter=self.rate_limiter,
                headers=self._headers(),
            )
            retrieved_at = datetime.now(UTC)
            if resp.status_code != 200:
                msg = f"SEC CompanyFacts returned HTTP {resp.status_code} for CIK {cik10}."
                return None, f"{url}#http_{resp.status_code}", _sha256_text(msg), retrieved_at, msg
            payload = resp.json()
            if not isinstance(payload, dict):
                msg = f"SEC CompanyFacts returned non-object JSON for CIK {cik10}."
                return None, f"{url}#invalid_json", _sha256_text(msg), retrieved_at, msg
            raw_ref, sha = self.payload_store.save_json("sec_edgar", f"companyfacts_{cik10}", payload)
            return payload, raw_ref, sha, retrieved_at, None
        except (httpx.HTTPError, RetryableHttpError, ValueError) as exc:
            msg = f"SEC CompanyFacts fetch failed for CIK {cik10}: {exc}"
            return None, f"{url}#error", _sha256_text(msg), retrieved_at, msg
        finally:
            if close_client:
                client.close()

    def detect_for_entity(
        self,
        target: EntityTarget,
        rules: list[ForensicRuleSpec],
        as_of_utc: datetime,
    ) -> ForensicDetectorResult:
        cutoff_utc = ensure_utc(as_of_utc)
        if target.market != "US":
            return ForensicDetectorResult(
                worker_name=self.worker_name,
                market="US",
                entities_evaluated=0,
                issues=[f"Skipped non-US entity {target.ticker} ({target.market})."],
            )

        db_filings = self._load_db_filings(target.entity_id, cutoff_utc)
        merged_by_key: dict[tuple[str, str], UsFilingInput] = {
            (f.source_provider, f.source_record_id): f for f in db_filings
        }
        issues: list[str] = []

        if self.fetch_live_submissions and target.cik:
            try:
                _normalize_cik10(target.cik)
                cal_first_date, _ = ExchangeCalendarService().get_calendar_bounds(normalize_exchange(target.exchange))
                start_d = max(date(2015, 1, 1), cal_first_date)
                end_d = min(cutoff_utc.date(), date(2027, 12, 30))
                if end_d >= start_d:
                    live_res = self.sec_worker.fetch_filings(
                        target=target,
                        start_date=start_d,
                        end_date=end_d,
                        target_forms=set(FORENSIC_SEC_FORMS),
                    )
                    issues.extend(live_res.issues)
                    for rec in live_res.filings:
                        if not isinstance(rec, FilingRecord):
                            continue
                        if ensure_utc(rec.published_at_utc) > cutoff_utc:
                            continue
                        key = (rec.source_provider, rec.source_record_id)
                        existing = merged_by_key.get(key)
                        if existing is None:
                            merged_by_key[key] = _filing_record_to_input(rec)
                        elif not existing.document_metadata and rec.document_metadata:
                            merged_by_key[key] = _filing_record_to_input(rec, existing_filing_id=existing.filing_id)
            except ValueError as exc:
                issues.append(str(exc))

        all_filings = sorted(
            merged_by_key.values(),
            key=lambda f: (ensure_utc(f.published_at_utc), f.source_record_id),
        )

        candidates: list[ForensicFlagCandidate] = []
        late_rule = _resolve_active_rule(rules, "US_SEC_NT_LATE_FILING", cutoff_utc)
        if late_rule is not None:
            candidates.extend(detect_late_filings(target, all_filings, late_rule, cutoff_utc))

        restate_rule = _resolve_active_rule(rules, "US_SEC_8K_RESTATEMENT_4_02", cutoff_utc)
        if restate_rule is not None:
            candidates.extend(detect_restatement_filings(target, all_filings, restate_rule, cutoff_utc))

        auditor_rule = _resolve_active_rule(rules, "US_SEC_8K_AUDITOR_CHANGE_4_01", cutoff_utc)
        if auditor_rule is not None:
            candidates.extend(detect_auditor_change_filings(target, all_filings, auditor_rule, cutoff_utc))

        delisting_rule = _resolve_active_rule(rules, "US_SEC_DELISTING_GOING_CONCERN", cutoff_utc)
        if delisting_rule is not None:
            candidates.extend(detect_delisting_going_concern_filings(target, all_filings, delisting_rule, cutoff_utc))

        form4_rule = _resolve_active_rule(rules, "US_FORM4_INSIDER_SELL_CLUSTER", cutoff_utc)
        if form4_rule is not None:
            candidates.extend(detect_form4_cluster(target, all_filings, form4_rule, cutoff_utc))

        xbrl_rule = _resolve_active_rule(rules, "US_XBRL_BENEISH_ACCRUALS", cutoff_utc)
        if self.fetch_xbrl and xbrl_rule is not None:
            if not target.cik:
                reason = f"Missing SEC CIK for {target.ticker}"
                issues.append(reason)
                candidates.append(
                    _build_indeterminate_xbrl_candidate(
                        target=target,
                        cik10="0000000000",
                        rule=xbrl_rule,
                        cutoff_utc=cutoff_utc,
                        raw_payload_reference=f"sec_edgar://companyfacts/missing_cik/{target.entity_id}",
                        payload_sha256=_sha256_text(reason),
                        retrieved_at_utc=datetime.now(UTC),
                        reason=reason,
                        missing_concepts=["CIK"],
                        db_session=self.db_session,
                    )
                )
            else:
                try:
                    cik10 = _normalize_cik10(target.cik)
                    accn_map = {
                        f.accession_number: ensure_utc(f.published_at_utc)
                        for f in all_filings
                        if f.accession_number
                    }
                    cf_payload, cf_ref, cf_sha, cf_ret, cf_err = self._fetch_companyfacts(cik10)
                    if cf_payload is None:
                        if cf_err:
                            issues.append(cf_err)
                        candidates.append(
                            _build_indeterminate_xbrl_candidate(
                                target=target,
                                cik10=cik10,
                                rule=xbrl_rule,
                                cutoff_utc=cutoff_utc,
                                raw_payload_reference=cf_ref,
                                payload_sha256=cf_sha,
                                retrieved_at_utc=cf_ret,
                                reason=cf_err or "SEC CompanyFacts payload unavailable",
                                missing_concepts=["CompanyFacts"],
                                db_session=self.db_session,
                            )
                        )
                    else:
                        xbrl_flags, xbrl_issues = detect_xbrl_beneish_accruals(
                            target=target,
                            companyfacts_payload=cf_payload,
                            rule=xbrl_rule,
                            as_of_utc=cutoff_utc,
                            raw_payload_reference=cf_ref,
                            payload_sha256=cf_sha,
                            retrieved_at_utc=cf_ret,
                            accn_published_map=accn_map,
                            db_session=self.db_session,
                        )
                        candidates.extend(xbrl_flags)
                        issues.extend(xbrl_issues)
                except ValueError as exc:
                    reason = f"Invalid SEC CIK {target.cik!r} for {target.ticker}: {exc}"
                    issues.append(reason)
                    candidates.append(
                        _build_indeterminate_xbrl_candidate(
                            target=target,
                            cik10="0000000000",
                            rule=xbrl_rule,
                            cutoff_utc=cutoff_utc,
                            raw_payload_reference=f"sec_edgar://companyfacts/invalid_cik/{target.entity_id}",
                            payload_sha256=_sha256_text(reason),
                            retrieved_at_utc=datetime.now(UTC),
                            reason=reason,
                            missing_concepts=["CIK"],
                            db_session=self.db_session,
                        )
                    )

        dedup_candidates: dict[tuple[UUID, str, str, str, str], ForensicFlagCandidate] = {}
        for cand in candidates:
            dedup_key = (
                cand.entity_id,
                cand.rule_id,
                cand.rule_version,
                cand.source_provider,
                cand.source_record_id,
            )
            dedup_candidates[dedup_key] = cand

        final_candidates = list(dedup_candidates.values())
        triggered_count = sum(1 for c in final_candidates if c.detection_status == "TRIGGERED")
        indet_count = sum(1 for c in final_candidates if c.detection_status == "INDETERMINATE_MISSING_DATA")
        return ForensicDetectorResult(
            worker_name=self.worker_name,
            market="US",
            entities_evaluated=1,
            flags_triggered=triggered_count,
            flags_indeterminate=indet_count,
            candidates=final_candidates,
            issues=issues,
        )


def _load_us_targets(session: Session) -> list[EntityTarget]:
    subq = (
        select(UniverseMembership.entity_id)
        .where(
            and_(
                UniverseMembership.universe_name == SANDBOX_48_UNIVERSE_NAME,
                UniverseMembership.market == "US",
            )
        )
        .distinct()
    )
    entities = list(
        session.execute(
            select(Entity)
            .where(
                and_(
                    Entity.entity_id.in_(subq),
                    Entity.primary_country == "US",
                    Entity.entity_type == "EQUITY",
                )
            )
            .order_by(Entity.source_record_id.asc())
        )
        .scalars()
        .all()
    )
    if not entities:
        entities = list(
            session.execute(
                select(Entity)
                .where(
                    and_(
                        Entity.primary_country == "US",
                        Entity.entity_type == "EQUITY",
                        Entity.status == "ACTIVE",
                    )
                )
                .order_by(Entity.source_record_id.asc())
            )
            .scalars()
            .all()
        )
    if not entities:
        return []

    eids = [e.entity_id for e in entities]
    idents = list(
        session.execute(
            select(SecurityIdentifier)
            .where(SecurityIdentifier.entity_id.in_(eids))
            .order_by(SecurityIdentifier.valid_to.is_(None).desc(), SecurityIdentifier.valid_from.desc())
        )
        .scalars()
        .all()
    )
    by_ent: dict[UUID, list[SecurityIdentifier]] = {}
    for ident in idents:
        by_ent.setdefault(ident.entity_id, []).append(ident)

    targets: list[EntityTarget] = []
    for ent in entities:
        ent_idents = by_ent.get(ent.entity_id, [])
        primary = next((i for i in ent_idents if i.ticker), None)
        ticker = primary.ticker if primary is not None and primary.ticker else (ent.cik or str(ent.entity_id))
        exchange = primary.exchange if primary is not None else "XNYS"
        cik = ent.cik or (primary.cik if primary is not None else None)
        targets.append(
            EntityTarget(
                entity_id=ent.entity_id,
                market="US",
                exchange=exchange,
                ticker=ticker,
                cik=cik,
                isin=ent.isin,
                currency="USD",
                entity_type=ent.entity_type,
                status=ent.status,
            )
        )
    return targets


def run_us_forensic_detection(
    session: Session,
    fetch_xbrl: bool = True,
    as_of_utc: datetime | None = None,
    http_client: httpx.Client | None = None,
    fetch_live_submissions: bool = True,
) -> ForensicDetectorResult:
    cutoff_utc = ensure_utc(as_of_utc) if as_of_utc is not None else datetime.now(UTC)
    us_rules = get_default_forensic_rules("US")
    upsert_forensic_rule_versions(session, us_rules)

    targets = _load_us_targets(session)
    worker = UsForensicWorker(
        db_session=session,
        http_client=http_client,
        fetch_live_submissions=fetch_live_submissions,
        fetch_xbrl=fetch_xbrl,
    )

    all_candidates: dict[tuple[UUID, str, str, str, str], ForensicFlagCandidate] = {}
    all_issues: list[str] = []
    entities_evaluated = 0

    for target in targets:
        res = worker.detect_for_entity(target=target, rules=us_rules, as_of_utc=cutoff_utc)
        entities_evaluated += res.entities_evaluated
        all_issues.extend(res.issues)
        for cand in res.candidates:
            key = (
                cand.entity_id,
                cand.rule_id,
                cand.rule_version,
                cand.source_provider,
                cand.source_record_id,
            )
            all_candidates[key] = cand

    persisted_list = list(all_candidates.values())
    if persisted_list:
        upsert_forensic_flags(session, persisted_list)
    session.flush()

    return ForensicDetectorResult(
        worker_name=worker.worker_name,
        market="US",
        entities_evaluated=entities_evaluated,
        flags_triggered=sum(1 for c in persisted_list if c.detection_status == "TRIGGERED"),
        flags_indeterminate=sum(1 for c in persisted_list if c.detection_status == "INDETERMINATE_MISSING_DATA"),
        candidates=persisted_list,
        issues=all_issues,
    )
