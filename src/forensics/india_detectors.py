import contextlib
import hashlib
import html
import json
import re
import xml.etree.ElementTree as ET
from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime
from datetime import time as dt_time
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Literal, Protocol, cast, runtime_checkable
from urllib.parse import urljoin
from uuid import UUID

import httpx
from curl_cffi import requests as cf_requests
from pydantic import BaseModel, ConfigDict
from sqlalchemy import and_, or_, select
from sqlalchemy.orm import Session

from forensics.evidence import sanitize_evidence_details, sanitize_source_ref
from forensics.models import (
    RuleConfigRecord,
    Step1DetectorReport,
    Step1FlagStatus,
    Step1ForensicFlag,
    Step1SeverityLevel,
)
from forensics.rule_engine import (
    get_step1_default_rules,
    sync_step1_rule_versions,
    upsert_step1_forensic_flags,
)
from pit_research.calendars import map_to_next_exec_session
from pit_research.db.models import Entity, Filing, SecurityIdentifier
from pit_research.db.temporal import ensure_utc, is_valid_at, normalize_to_utc
from pit_research.ingestion.base import RawPayloadStore, TokenBucketRateLimiter
from pit_research.ingestion.india_market import (
    DEFAULT_BROWSER_HEADERS,
    IST,
    NSE_HOME_URL,
    parse_indian_timestamp,
)
from pit_research.ingestion.retry import (
    ConfigurableRateLimiter,
    RetryableHttpError,
    RetryConfig,
    execute_with_retry,
    parse_retry_after,
)

FLAG_IN_AUDITOR_RESIGNATION = "IN_AUDITOR_RESIGNATION"
FLAG_IN_RPT_EXPOSURE = "IN_RPT_EXPOSURE"
FLAG_IN_STANDALONE_CONSOLIDATED_DIVERGENCE = "IN_STANDALONE_CONSOLIDATED_DIVERGENCE"
FLAG_IN_PROMOTER_PLEDGE_SPIKE = "IN_PROMOTER_PLEDGE_SPIKE"
FLAG_IN_SEBI_ORDER = "IN_SEBI_ORDER"

STEP1_INDIA_RULE_VERSION = "v1.0.0"

NSE_FIN_RESULTS_URL = "https://www.nseindia.com/api/corporates-financial-results"
NSE_RESULTS_COMPARISION_URL = "https://www.nseindia.com/api/results-comparision"
NSE_SHP_MASTER_URL = "https://www.nseindia.com/api/corporate-share-holdings-master"
NSE_PLEDGE_DATA_URL = "https://www.nseindia.com/api/corporate-pledgedata"
SEBI_ORDERS_LISTING_URL = "https://www.sebi.gov.in/sebiweb/home/HomeAction.do?doListing=yes&sid=2&ssid=9&smid=2"
SEBI_RSS_URL = "https://www.sebi.gov.in/sebirss.xml"
SEBI_BASE_URL = "https://www.sebi.gov.in"

_DEC6 = Decimal("0.000001")
_SCORE_Q = Decimal("0.01")

_INR_MULTIPLIERS: dict[str, Decimal] = {
    "INR": Decimal("1"),
    "LAKHS": Decimal("100000"),
    "LAKH": Decimal("100000"),
    "CRORES": Decimal("10000000"),
    "CRORE": Decimal("10000000"),
}

_MONTH_MAP: dict[str, int] = {
    "jan": 1,
    "january": 1,
    "feb": 2,
    "february": 2,
    "mar": 3,
    "march": 3,
    "apr": 4,
    "april": 4,
    "may": 5,
    "jun": 6,
    "june": 6,
    "jul": 7,
    "july": 7,
    "aug": 8,
    "august": 8,
    "sep": 9,
    "sept": 9,
    "september": 9,
    "oct": 10,
    "october": 10,
    "nov": 11,
    "november": 11,
    "dec": 12,
    "december": 12,
}

_AUDITOR_CONTEXT_RE = re.compile(
    r"\b(?:auditor|auditors|chartered\s+accountants|change\s+in\s+auditors?)\b",
    re.IGNORECASE,
)
_NON_STATUTORY_AUDITOR_RE = re.compile(
    r"\b(?:secretarial\s+auditor|internal\s+auditor|cost\s+auditor|tax\s+auditor|gst\s+auditor)\b",
    re.IGNORECASE,
)
_STATUTORY_AUDITOR_RE = re.compile(r"\b(?:statutory|joint\s+statutory)\s+auditor(?:s)?\b", re.IGNORECASE)
_AUDITOR_RESIGN_RE = re.compile(
    r"(?:\b(?:resignation|resigned|stepped\s+down|stepping\s+down|vacated\s+office|vacation\s+of\s+office|"
    r"cessation\s+due\s+to\s+resignation|tendered\s+resignation)\b)",
    re.IGNORECASE,
)
_AUDITOR_REMOVAL_RE = re.compile(
    r"\b(?:removal\s+of\s+(?:the\s+)?(?:statutory\s+)?auditor(?:s)?|"
    r"(?:statutory\s+)?auditor(?:s)?\s+(?:has|have|was|were)\s+removed|"
    r"special\s+notice\s+for\s+removal|termination\s+of\s+(?:statutory\s+)?auditor)\b",
    re.IGNORECASE,
)
_AUDITOR_RETIREMENT_RE = re.compile(
    r"\b(?:retirement\s+of\s+(?:the\s+)?(?:statutory\s+)?auditor(?:s)?|"
    r"(?:statutory\s+)?auditor(?:s)?\s+retired|retired\s+on\s+completion|superannuation)\b",
    re.IGNORECASE,
)
_AUDITOR_ROTATION_RE = re.compile(
    r"\b(?:rotation|mandatory\s+(?:auditor\s+)?rotation|completion\s+of\s+(?:their\s+)?term|"
    r"expiry\s+of\s+(?:their\s+)?term|conclusion\s+of\s+(?:the\s+)?\d+(?:st|nd|rd|th)\s+agm|"
    r"term\s+of\s+(?:5|five)\s+consecutive\s+years|re[\s-]*appointment|c\s*&\s*ag|cag)\b",
    re.IGNORECASE,
)
_CHANGE_IN_AUDITORS_TYPE_RE = re.compile(r"\bchange\s+in\s+auditors?\b", re.IGNORECASE)
_AUDITOR_NAME_RE = re.compile(
    r"(?:M/s\.?\s+)?([A-Z][A-Za-z0-9&.,'\-\s]{2,90}?\b(?:LLP|Chartered\s+Accountants|&\s*Co\.?|&\s*Associates|Associates|Partners))",
)
_EFFECTIVE_DATE_RE = re.compile(
    r"(?:w\.?\s*e\.?\s*f\.?|with\s+effect\s+from|effective\s+(?:from|date(?:\s+is)?|as\s+of))\s*[:\-]?\s*"
    r"(?:close\s+of\s+business\s+hours\s+on\s+)?"
    r"(\d{1,2}(?:st|nd|rd|th)?[\s,/-]+(?:[A-Za-z]+|\d{1,2})[\s,/-]+\d{4}|\d{4}-\d{2}-\d{2})",
    re.IGNORECASE,
)
_RESIGNATION_REASON_RE = re.compile(
    r"(?:reason(?:s)?\s+(?:for\s+resignation|stated|cited)?\s*[:\-]|due\s+to|owing\s+to|citing)\s+"
    r"([^.;\n]{5,240})",
    re.IGNORECASE,
)

_RPT_FILING_RE = re.compile(
    r"\b(?:related\s+party\s+transactions?|reg(?:ulation)?\.?\s*23\s*\(\s*9\s*\)|rpt\s+disclosure)\b",
    re.IGNORECASE,
)

_SEBI_ORDER_TR_RE = re.compile(r"<tr[^>]*>(.*?)</tr>", re.IGNORECASE | re.DOTALL)
_SEBI_TD_RE = re.compile(r"<td[^>]*>(.*?)</td>", re.IGNORECASE | re.DOTALL)
_SEBI_ANCHOR_RE = re.compile(r'<a[^>]+href=["\']([^"\']+)["\'][^>]*>(.*?)</a>', re.IGNORECASE | re.DOTALL)
_HTML_TAG_RE = re.compile(r"<[^>]+>")

_SEBI_REG_CITATION_RE = re.compile(
    r"\bsebi\s*\([^)]{3,120}\)\s*(?:regulations?|guidelines?|circulars?)\b",
    re.IGNORECASE,
)
_SEBI_ENFORCEMENT_ACTION_RE = re.compile(
    r"(?:\b(?:sebi|securities\s+and\s+exchange\s+board\s+of\s+india)\b.{0,80}"
    r"\b(?:order|adjudication|show\s+cause|scn|penalty|restraint|settlement|confirmatory|interim)\b|"
    r"\b(?:order|adjudication|show\s+cause|scn|penalty|restraint|settlement)\b.{0,80}"
    r"\b(?:sebi|securities\s+and\s+exchange\s+board\s+of\s+india)\b|"
    r"\b(?:securities\s+appellate\s+tribunal|adjudicating\s+officer|whole\s+time\s+member)\b)",
    re.IGNORECASE,
)
_NON_SEBI_ACTION_RE = re.compile(
    r"\b(?:gst|goods\s+and\s+services\s+tax|cgst|sgst|igst|customs|excise|service\s+tax|"
    r"income\s+tax|department\s+of\s+telecommunications|dot|stx)\b",
    re.IGNORECASE,
)
_ACTION_TAKEN_TYPE_RE = re.compile(
    r"\baction\s*\(s\)\s*(?:taken|initiated)\s+or\s+orders?\s+passed\b",
    re.IGNORECASE,
)
_LEGAL_SUFFIX_RE = re.compile(
    r"\b(?:limited|ltd\.?|private|pvt\.?|public|inc\.?|corp\.?|corporation|plc|co\.?|company)\b",
    re.IGNORECASE,
)
_MATTER_OF_RE = re.compile(r"\bin\s+the\s+matter\s+of\s+(.+?)(?:$|\s+bearing|\s+dated|\s+under)", re.IGNORECASE)

_DATE_ISO_RE = re.compile(r"^(\d{4})-(\d{2})-(\d{2})$")
_DATE_DMY_TXT_RE = re.compile(r"^(\d{1,2})(?:st|nd|rd|th)?[\s,-]+([a-zA-Z]+)[\s,.-]+(\d{4})$")
_DATE_MDY_TXT_RE = re.compile(r"^([a-zA-Z]+)\s+(\d{1,2})(?:st|nd|rd|th)?[\s,]+(\d{4})$")
_DATE_DMY_NUM_RE = re.compile(r"^(\d{1,2})[./-](\d{1,2})[./-](\d{4})$")


class _ResponseProtocol(Protocol):
    @property
    def status_code(self) -> int: ...

    @property
    def text(self) -> str: ...

    @property
    def content(self) -> bytes: ...

    @property
    def headers(self) -> Mapping[str, str]: ...

    def json(self) -> Any: ...


class _HttpSessionProtocol(Protocol):
    def get(self, url: str, **kwargs: Any) -> _ResponseProtocol: ...

    def close(self) -> Any: ...


@runtime_checkable
class IndiaFilingRecordLike(Protocol):
    @property
    def filing_id(self) -> UUID: ...

    @property
    def entity_id(self) -> UUID: ...

    @property
    def market(self) -> str: ...

    @property
    def exchange(self) -> str: ...

    @property
    def filing_type(self) -> str: ...

    @property
    def headline(self) -> str | None: ...

    @property
    def reporting_period_end(self) -> date | None: ...

    @property
    def source_published_at(self) -> datetime: ...

    @property
    def source_timezone(self) -> str: ...

    @property
    def published_at_utc(self) -> datetime: ...

    @property
    def next_exec_session_open_utc(self) -> datetime: ...

    @property
    def source_provider(self) -> str: ...

    @property
    def source_record_id(self) -> str: ...

    @property
    def source_url(self) -> str | None: ...

    @property
    def raw_payload_reference(self) -> str: ...

    @property
    def payload_sha256(self) -> str: ...

    @property
    def document_metadata(self) -> dict[str, Any] | None: ...


class AuditorAnnouncementClassification(BaseModel):
    model_config = ConfigDict(frozen=True)

    disposition: Literal[
        "RESIGNATION",
        "REMOVAL",
        "RETIREMENT",
        "ORDINARY_ROTATION",
        "INDETERMINATE",
        "UNRELATED",
    ]
    auditor_scope: Literal["STATUTORY", "SECRETARIAL", "INTERNAL", "COST", "UNKNOWN"]
    auditor_identity: str | None = None
    effective_date: date | None = None
    reason_for_resignation: str | None = None
    is_adverse: bool = False


class RptFinancialInput(BaseModel):
    model_config = ConfigDict(frozen=True)

    entity_id: UUID
    filing_id: UUID | None = None
    exchange: str = "XNSE"
    source_record_id: str
    source_provider: str = "nse_india"
    source_ref: str
    raw_payload_reference: str | None = None
    payload_sha256: str
    filed_at_utc: datetime
    source_published_at: datetime
    source_timezone: str = "Asia/Kolkata"
    reporting_period_end: date
    period_start: date | None = None
    basis: Literal["CONSOLIDATED", "STANDALONE"]
    period_kind: Literal["QUARTERLY", "HALF_YEARLY", "NINE_MONTHS", "ANNUAL"]
    is_cumulative: bool = False
    rpt_amount_raw: Decimal | None = None
    rpt_unit: Literal["INR", "LAKHS", "CRORES"] = "INR"
    total_revenue_raw: Decimal | None = None
    revenue_unit: Literal["INR", "LAKHS", "CRORES"] = "INR"
    net_worth_raw: Decimal | None = None
    net_worth_unit: Literal["INR", "LAKHS", "CRORES"] = "INR"
    machine_readable: bool = True
    unavailability_reason: str | None = None


class FinancialResultPeriodRecord(BaseModel):
    model_config = ConfigDict(frozen=True)

    symbol: str
    basis: Literal["CONSOLIDATED", "STANDALONE"]
    from_date: date
    to_date: date
    is_cumulative: bool
    relating_to: str = ""
    audited: str = ""
    filed_at_utc: datetime
    source_published_at: datetime
    source_timezone: str = "Asia/Kolkata"
    source_record_id: str
    source_ref: str
    raw_payload_reference: str | None = None
    payload_sha256: str
    pat_inr: Decimal | None = None
    total_debt_inr: Decimal | None = None
    debt_equity_ratio: Decimal | None = None
    receivables_inr: Decimal | None = None
    revenue_inr: Decimal | None = None
    is_restated: bool = False
    metrics_fetched: bool = True


class PromoterPledgeObservation(BaseModel):
    model_config = ConfigDict(frozen=True)

    symbol: str
    quarter_end: date
    filed_at_utc: datetime
    source_published_at: datetime
    source_timezone: str = "Asia/Kolkata"
    source_provider: str
    source_record_id: str
    source_ref: str
    raw_payload_reference: str | None = None
    payload_sha256: str
    promoter_holding_pct: Decimal | None = None
    promoter_shares_held: Decimal | None = None
    promoter_shares_pledged: Decimal | None = None
    total_issued_shares: Decimal | None = None
    pledged_pct_of_promoter_holding: Decimal | None = None
    pledged_pct_of_total_shares: Decimal | None = None


class SebiOrderRecord(BaseModel):
    model_config = ConfigDict(frozen=True)

    order_id: str
    title: str
    entity_name: str | None = None
    order_date: date | None = None
    publication_timestamp_utc: datetime
    source_published_at: datetime
    source_timezone: str = "Asia/Kolkata"
    order_type: str
    violation_category: str
    outcome_status: Literal["ALLEGATION_SCN", "INTERIM_DIRECTION", "FINAL_ORDER", "DISMISSED"]
    source_provider: str
    source_ref: str
    raw_payload_reference: str | None = None
    payload_sha256: str


def get_step1_india_rules(
    rule_version: str = STEP1_INDIA_RULE_VERSION,
) -> list[RuleConfigRecord]:
    defaults = get_step1_default_rules("IN")
    if rule_version == STEP1_INDIA_RULE_VERSION:
        return defaults
    return [r.model_copy(update={"rule_version": rule_version}) for r in defaults]


def _build_rule_lookup(
    rules: Sequence[RuleConfigRecord] | Mapping[str, RuleConfigRecord] | None,
    as_of_utc: datetime,
) -> dict[str, RuleConfigRecord]:
    source_rules = (
        list(rules.values())
        if isinstance(rules, Mapping)
        else list(rules)
        if rules is not None
        else get_step1_india_rules()
    )
    resolved: dict[str, RuleConfigRecord] = {}
    for r in source_rules:
        if r.market in ("IN", "ALL") and is_valid_at(r.valid_from, r.valid_to, as_of_utc):
            resolved[r.flag_type] = r
    return resolved


def _q6(val: Decimal) -> Decimal:
    return val.quantize(_DEC6, rounding=ROUND_HALF_UP)


def _q_score(val: Decimal) -> Decimal:
    clamped = min(Decimal("100.00"), max(Decimal("0.00"), val))
    return clamped.quantize(_SCORE_Q, rounding=ROUND_HALF_UP)


def _parse_decimal(raw: Any) -> Decimal | None:
    if raw is None or isinstance(raw, bool):
        return None
    cleaned = str(raw).strip().replace(",", "")
    if not cleaned or cleaned in ("-", "NA", "N/A", "null", "None"):
        return None
    try:
        return Decimal(cleaned)
    except InvalidOperation:
        return None


def _parse_date_flexible(raw: Any) -> date | None:
    if isinstance(raw, date) and not isinstance(raw, datetime):
        return raw
    if not raw or not isinstance(raw, str):
        return None
    cleaned = " ".join(raw.strip().split())
    if not cleaned or cleaned in ("-", "NA", "N/A", "null", "None"):
        return None
    m_iso = _DATE_ISO_RE.match(cleaned)
    if m_iso:
        try:
            return date(int(m_iso.group(1)), int(m_iso.group(2)), int(m_iso.group(3)))
        except ValueError:
            return None
    m_dmy = _DATE_DMY_TXT_RE.match(cleaned)
    if m_dmy:
        month = _MONTH_MAP.get(m_dmy.group(2).lower())
        if month is not None:
            try:
                return date(int(m_dmy.group(3)), month, int(m_dmy.group(1)))
            except ValueError:
                return None
    m_mdy = _DATE_MDY_TXT_RE.match(cleaned)
    if m_mdy:
        month = _MONTH_MAP.get(m_mdy.group(1).lower())
        if month is not None:
            try:
                return date(int(m_mdy.group(3)), month, int(m_mdy.group(2)))
            except ValueError:
                return None
    m_num = _DATE_DMY_NUM_RE.match(cleaned)
    if m_num:
        try:
            return date(int(m_num.group(3)), int(m_num.group(2)), int(m_num.group(1)))
        except ValueError:
            return None
    return None


def _map_exec_open(exchange: str, filed_at_utc: datetime, db_session: Session | None = None) -> datetime:
    mapped = map_to_next_exec_session(
        exchange=exchange,
        published_at_utc=ensure_utc(filed_at_utc),
        db_session=db_session,
    )
    return ensure_utc(mapped.next_exec_session_open_utc)


def _extract_combined_text(
    filing_type: str,
    headline: str | None,
    document_metadata: Mapping[str, Any] | None,
) -> tuple[str, str, str, str]:
    meta = document_metadata or {}
    ft = " ".join(str(filing_type or "").split())
    subcat = " ".join(str(meta.get("subcatname") or "").split())
    hd = " ".join(str(headline or "").split())
    extra = " ".join(
        str(meta.get(k) or "")
        for k in ("summary", "description", "remarks", "category_description", "extracted_text")
        if meta.get(k)
    )
    combined = " | ".join(part for part in (ft, subcat, hd, " ".join(extra.split())) if part)
    return ft, subcat, hd, combined


def _create_browser_session(timeout_seconds: float) -> _HttpSessionProtocol:
    return cast(_HttpSessionProtocol, cf_requests.Session(impersonate="chrome", timeout=timeout_seconds))


def _get_with_retry(
    session: _HttpSessionProtocol,
    url: str,
    *,
    retry_config: RetryConfig,
    rate_limiter: ConfigurableRateLimiter | TokenBucketRateLimiter,
    params: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    timeout_seconds: float = 30.0,
) -> _ResponseProtocol:
    def _call() -> _ResponseProtocol:
        try:
            resp = session.get(url, params=params, headers=headers, timeout=timeout_seconds)
        except cf_requests.exceptions.RequestException as exc:
            raise RetryableHttpError(status_code=504, message=f"Transport error from {url}: {exc}") from exc
        if resp.status_code in retry_config.retryable_status_codes:
            retry_after = parse_retry_after(resp.headers.get("Retry-After"))
            raise RetryableHttpError(
                status_code=resp.status_code,
                message=f"HTTP {resp.status_code} from {url}",
                retry_after_seconds=retry_after,
            )
        return resp

    resp, _ = execute_with_retry(_call, config=retry_config, rate_limiter=rate_limiter)
    return resp


def _save_raw_bytes(
    payload_store: RawPayloadStore | None,
    provider: str,
    category: str,
    raw_bytes: bytes,
    ext: str,
    fallback_ref: str,
) -> tuple[str, str]:
    if payload_store is not None:
        return payload_store.save_bytes(provider, category, raw_bytes, ext=ext)
    return fallback_ref, hashlib.sha256(raw_bytes).hexdigest()


def _save_raw_json(
    payload_store: RawPayloadStore | None,
    provider: str,
    category: str,
    data: Any,
    fallback_ref: str,
) -> tuple[str, str]:
    encoded = json.dumps(data, sort_keys=True, separators=(",", ":"), default=str).encode("utf-8")
    return _save_raw_bytes(payload_store, provider, category, encoded, "json", fallback_ref)


def resolve_historical_entity_ticker(
    session: Session,
    entity_id: UUID,
    as_of_utc: datetime,
) -> tuple[str, str]:
    ts = ensure_utc(as_of_utc)
    ident = (
        session.execute(
            select(SecurityIdentifier)
            .where(
                and_(
                    SecurityIdentifier.entity_id == entity_id,
                    SecurityIdentifier.valid_from <= ts,
                    or_(SecurityIdentifier.valid_to.is_(None), SecurityIdentifier.valid_to > ts),
                )
            )
            .order_by(SecurityIdentifier.valid_from.desc())
        )
        .scalars()
        .first()
    )
    if ident is not None and ident.ticker:
        return ident.ticker, ident.exchange
    fallback = (
        session.execute(
            select(SecurityIdentifier)
            .where(SecurityIdentifier.entity_id == entity_id)
            .order_by(SecurityIdentifier.valid_from.asc())
        )
        .scalars()
        .first()
    )
    if fallback is not None and fallback.ticker:
        return fallback.ticker, fallback.exchange
    entity = session.execute(select(Entity).where(Entity.entity_id == entity_id)).scalar_one()
    return entity.legal_name, "XNSE"


def classify_auditor_announcement(
    filing_type: str,
    headline: str | None,
    document_metadata: Mapping[str, Any] | None = None,
) -> AuditorAnnouncementClassification:
    ft, subcat, hd, combined = _extract_combined_text(filing_type, headline, document_metadata)
    if not _AUDITOR_CONTEXT_RE.search(combined):
        return AuditorAnnouncementClassification(
            disposition="UNRELATED",
            auditor_scope="UNKNOWN",
            is_adverse=False,
        )

    scope: Literal["STATUTORY", "SECRETARIAL", "INTERNAL", "COST", "UNKNOWN"] = "UNKNOWN"
    if _STATUTORY_AUDITOR_RE.search(combined):
        scope = "STATUTORY"
    elif _NON_STATUTORY_AUDITOR_RE.search(combined):
        lowered = combined.lower()
        if "secretarial auditor" in lowered:
            scope = "SECRETARIAL"
        elif "internal auditor" in lowered:
            scope = "INTERNAL"
        elif "cost auditor" in lowered:
            scope = "COST"

    auditor_match = _AUDITOR_NAME_RE.search(combined)
    auditor_identity = " ".join(auditor_match.group(1).split()) if auditor_match else None

    eff_match = _EFFECTIVE_DATE_RE.search(combined)
    effective_date = _parse_date_flexible(eff_match.group(1)) if eff_match else None

    reason_match = _RESIGNATION_REASON_RE.search(combined)
    reason_text = " ".join(reason_match.group(1).split()) if reason_match else None

    if scope in ("SECRETARIAL", "INTERNAL", "COST") and not _AUDITOR_RESIGN_RE.search(combined):
        return AuditorAnnouncementClassification(
            disposition="ORDINARY_ROTATION",
            auditor_scope=scope,
            auditor_identity=auditor_identity,
            effective_date=effective_date,
            reason_for_resignation=reason_text,
            is_adverse=False,
        )

    if _AUDITOR_RESIGN_RE.search(combined):
        return AuditorAnnouncementClassification(
            disposition="RESIGNATION",
            auditor_scope=scope,
            auditor_identity=auditor_identity,
            effective_date=effective_date,
            reason_for_resignation=reason_text,
            is_adverse=scope in ("STATUTORY", "UNKNOWN"),
        )

    if _AUDITOR_REMOVAL_RE.search(combined):
        return AuditorAnnouncementClassification(
            disposition="REMOVAL",
            auditor_scope=scope,
            auditor_identity=auditor_identity,
            effective_date=effective_date,
            reason_for_resignation=reason_text,
            is_adverse=scope in ("STATUTORY", "UNKNOWN"),
        )

    if _AUDITOR_RETIREMENT_RE.search(combined):
        return AuditorAnnouncementClassification(
            disposition="RETIREMENT",
            auditor_scope=scope,
            auditor_identity=auditor_identity,
            effective_date=effective_date,
            reason_for_resignation=reason_text,
            is_adverse=False,
        )

    if _AUDITOR_ROTATION_RE.search(combined) or (
        re.search(r"\bappointment\s+of\b", combined, re.IGNORECASE)
        and not _CHANGE_IN_AUDITORS_TYPE_RE.search(ft)
        and not _CHANGE_IN_AUDITORS_TYPE_RE.search(subcat)
    ):
        return AuditorAnnouncementClassification(
            disposition="ORDINARY_ROTATION",
            auditor_scope=scope,
            auditor_identity=auditor_identity,
            effective_date=effective_date,
            reason_for_resignation=reason_text,
            is_adverse=False,
        )

    if (
        _CHANGE_IN_AUDITORS_TYPE_RE.search(ft)
        or _CHANGE_IN_AUDITORS_TYPE_RE.search(subcat)
        or _CHANGE_IN_AUDITORS_TYPE_RE.search(hd)
    ):
        return AuditorAnnouncementClassification(
            disposition="INDETERMINATE",
            auditor_scope=scope,
            auditor_identity=auditor_identity,
            effective_date=effective_date,
            reason_for_resignation=reason_text,
            is_adverse=False,
        )

    return AuditorAnnouncementClassification(
        disposition="UNRELATED",
        auditor_scope=scope,
        auditor_identity=auditor_identity,
        effective_date=effective_date,
        reason_for_resignation=reason_text,
        is_adverse=False,
    )


def evaluate_auditor_resignation_filings(
    filings: Sequence[IndiaFilingRecordLike],
    rule: RuleConfigRecord,
    as_of_utc: datetime,
    db_session: Session | None = None,
) -> list[Step1ForensicFlag]:
    as_of = ensure_utc(as_of_utc)
    flags: list[Step1ForensicFlag] = []
    emit_indeterminate = bool(rule.parameters.get("flag_indeterminate_generic_change", True))

    for filing in filings:
        if filing.market != "IN":
            continue
        src_tz = filing.source_timezone or "Asia/Kolkata"
        filed_utc = ensure_utc(filing.published_at_utc)
        if filed_utc > as_of:
            continue
        classification = classify_auditor_announcement(
            filing.filing_type,
            filing.headline,
            filing.document_metadata,
        )
        if classification.disposition in ("UNRELATED", "RETIREMENT", "ORDINARY_ROTATION"):
            continue
        if classification.disposition == "INDETERMINATE" and not emit_indeterminate:
            continue
        if not classification.is_adverse and classification.disposition != "INDETERMINATE":
            continue

        src_pub = normalize_to_utc(filing.source_published_at, src_tz)
        exec_open = ensure_utc(filing.next_exec_session_open_utc)
        if exec_open < filed_utc:
            exec_open = _map_exec_open(filing.exchange, filed_utc, db_session=db_session)

        is_indeterminate = classification.disposition == "INDETERMINATE"
        status: Step1FlagStatus = "INDETERMINATE" if is_indeterminate else "ACTIVE"
        sev_level: Step1SeverityLevel = (
            "LOW"
            if is_indeterminate
            else "CRITICAL"
            if classification.disposition == "RESIGNATION"
            else "HIGH"
        )
        sev_score = (
            Decimal("25.00")
            if is_indeterminate
            else Decimal("92.00")
            if classification.disposition == "RESIGNATION"
            else Decimal("85.00")
        )
        source_ref = (filing.source_url or filing.raw_payload_reference)[:512]
        evidence_payload: dict[str, Any] = {
            "announcement_id": filing.source_record_id,
            "disposition": classification.disposition,
            "auditor_scope": classification.auditor_scope,
            "auditor_identity": classification.auditor_identity,
            "effective_date": classification.effective_date.isoformat() if classification.effective_date else None,
            "reason_for_resignation": classification.reason_for_resignation,
            "filing_type": filing.filing_type,
            "headline": (filing.headline or "")[:400],
            "raw_payload_reference": filing.raw_payload_reference,
            "filed_at_ist": filed_utc.astimezone(IST).isoformat(),
        }
        if is_indeterminate:
            evidence_payload["reason"] = (
                "Generic 'Change in Auditors' headline without machine-readable attachment text; "
                "cannot distinguish resignation from ordinary rotation without PDF inspection."
            )

        flags.append(
            Step1ForensicFlag(
                entity_id=filing.entity_id,
                filing_id=filing.filing_id,
                flag_type=FLAG_IN_AUDITOR_RESIGNATION,
                market="IN",
                exchange=filing.exchange,
                rule_id=rule.rule_id,
                rule_version=rule.rule_version,
                detector_version=rule.detector_version,
                category=rule.category,
                severity_score=sev_score,
                severity_level=sev_level,
                metric_value=None,
                threshold_value=None,
                metric_unit=None,
                filed_at_utc=filed_utc,
                source_published_at=src_pub,
                source_timezone="Asia/Kolkata",
                next_exec_session_open_utc=exec_open,
                reporting_period_end=filing.reporting_period_end,
                source_ref=source_ref,
                source_record_id=filing.source_record_id[:192],
                source_provider=filing.source_provider,
                payload_sha256=filing.payload_sha256,
                evidence=evidence_payload,
                evidence_summary=(
                    f"Auditor {classification.disposition}: "
                    f"{classification.auditor_identity or 'unspecified auditor'} "
                    f"({filing.filing_type})"
                )[:500],
                flag_status=status,
            )
        )
    return flags


def normalize_inr_amount(amount: Decimal, unit: str) -> Decimal:
    mult = _INR_MULTIPLIERS.get(unit.strip().upper())
    if mult is None:
        raise ValueError(f"Unsupported INR unit: {unit!r}")
    return amount * mult


def deduplicate_rpt_periods(records: Sequence[RptFinancialInput], as_of_utc: datetime) -> list[RptFinancialInput]:
    as_of = ensure_utc(as_of_utc)
    latest: dict[tuple[UUID, str, str, date], RptFinancialInput] = {}
    for rec in records:
        filed = ensure_utc(rec.filed_at_utc)
        if filed > as_of:
            continue
        key = (rec.entity_id, rec.basis, rec.period_kind, rec.reporting_period_end)
        prev = latest.get(key)
        if prev is None or filed > ensure_utc(prev.filed_at_utc):
            latest[key] = rec
    return sorted(
        latest.values(),
        key=lambda r: (r.entity_id, r.basis, r.period_kind, r.reporting_period_end, ensure_utc(r.filed_at_utc)),
    )


def evaluate_rpt_record(
    record: RptFinancialInput,
    rule: RuleConfigRecord,
    prior_year_record: RptFinancialInput | None = None,
    db_session: Session | None = None,
) -> Step1ForensicFlag | None:
    filed_utc = ensure_utc(record.filed_at_utc)
    src_pub = ensure_utc(record.source_published_at)
    exec_open = _map_exec_open(record.exchange, filed_utc, db_session=db_session)

    rev_thresh = Decimal(
        str(
            rule.parameters.get(
                "rpt_to_revenue_threshold",
                rule.parameters.get("revenue_ratio_threshold", "0.10"),
            )
        )
    )
    nw_thresh = Decimal(
        str(
            rule.parameters.get(
                "rpt_to_net_worth_threshold",
                rule.parameters.get("net_worth_ratio_threshold", "0.10"),
            )
        )
    )
    yoy_thresh = Decimal(
        str(
            rule.parameters.get(
                "yoy_increase_threshold",
                rule.parameters.get("yoy_increase_ratio_threshold", "0.50"),
            )
        )
    )
    raw_ref = record.raw_payload_reference or record.source_ref
    clean_source_ref = sanitize_source_ref(record.source_ref, raw_ref)

    if not record.machine_readable or record.rpt_amount_raw is None:
        return Step1ForensicFlag(
            entity_id=record.entity_id,
            filing_id=record.filing_id,
            flag_type=FLAG_IN_RPT_EXPOSURE,
            market="IN",
            exchange=record.exchange,
            rule_id=rule.rule_id,
            rule_version=rule.rule_version,
            detector_version=rule.detector_version,
            category=rule.category,
            severity_score=Decimal("20.00"),
            severity_level="LOW",
            metric_value=None,
            threshold_value=_q6(rev_thresh),
            metric_unit="RATIO",
            filed_at_utc=filed_utc,
            source_published_at=src_pub,
            source_timezone=record.source_timezone,
            next_exec_session_open_utc=exec_open,
            reporting_period_end=record.reporting_period_end,
            source_ref=clean_source_ref,
            source_record_id=record.source_record_id[:192],
            source_provider=record.source_provider,
            payload_sha256=record.payload_sha256,
            evidence=sanitize_evidence_details(
                {
                    "basis": record.basis,
                    "period_kind": record.period_kind,
                    "is_cumulative": record.is_cumulative,
                    "machine_readable": False,
                    "raw_payload_reference": raw_ref,
                    "reason": record.unavailability_reason
                    or "RPT announcement lacks machine-readable XBRL/numeric table (PDF-only attachment).",
                }
            ),
            evidence_summary=(
                f"RPT {record.basis} {record.period_kind} indeterminate: numeric RPT table unavailable."
            ),
            flag_status="INDETERMINATE",
        )

    rpt_inr = normalize_inr_amount(record.rpt_amount_raw, record.rpt_unit)
    rev_inr = (
        normalize_inr_amount(record.total_revenue_raw, record.revenue_unit)
        if record.total_revenue_raw is not None
        else None
    )
    nw_inr = (
        normalize_inr_amount(record.net_worth_raw, record.net_worth_unit)
        if record.net_worth_raw is not None
        else None
    )

    rev_ratio = _q6(rpt_inr / rev_inr) if (rev_inr is not None and rev_inr > 0) else None
    nw_ratio = _q6(rpt_inr / nw_inr) if (nw_inr is not None and nw_inr > 0) else None

    if rev_ratio is None and nw_ratio is None:
        return Step1ForensicFlag(
            entity_id=record.entity_id,
            filing_id=record.filing_id,
            flag_type=FLAG_IN_RPT_EXPOSURE,
            market="IN",
            exchange=record.exchange,
            rule_id=rule.rule_id,
            rule_version=rule.rule_version,
            detector_version=rule.detector_version,
            category=rule.category,
            severity_score=Decimal("25.00"),
            severity_level="LOW",
            metric_value=None,
            threshold_value=_q6(rev_thresh),
            metric_unit="RATIO",
            filed_at_utc=filed_utc,
            source_published_at=src_pub,
            source_timezone=record.source_timezone,
            next_exec_session_open_utc=exec_open,
            reporting_period_end=record.reporting_period_end,
            source_ref=clean_source_ref,
            source_record_id=record.source_record_id[:192],
            source_provider=record.source_provider,
            payload_sha256=record.payload_sha256,
            evidence=sanitize_evidence_details(
                {
                    "basis": record.basis,
                    "period_kind": record.period_kind,
                    "is_cumulative": record.is_cumulative,
                    "rpt_inr": str(rpt_inr),
                    "total_revenue_inr": str(rev_inr) if rev_inr is not None else None,
                    "net_worth_inr": str(nw_inr) if nw_inr is not None else None,
                    "non_positive_or_missing_denominators": True,
                    "raw_payload_reference": raw_ref,
                    "reason": "Total revenue and net worth denominators are missing or <= 0.",
                }
            ),
            evidence_summary=(
                f"RPT {record.basis} {record.period_kind} indeterminate: non-positive or missing denominators."
            ),
            flag_status="INDETERMINATE",
        )

    yoy_increase_ratio: Decimal | None = None
    yoy_unusual = False
    if (
        prior_year_record is not None
        and prior_year_record.machine_readable
        and prior_year_record.rpt_amount_raw is not None
        and prior_year_record.basis == record.basis
        and prior_year_record.period_kind == record.period_kind
        and ensure_utc(prior_year_record.filed_at_utc) <= filed_utc
    ):
        prior_inr = normalize_inr_amount(prior_year_record.rpt_amount_raw, prior_year_record.rpt_unit)
        if prior_inr > 0:
            yoy_increase_ratio = _q6((rpt_inr - prior_inr) / prior_inr)
            yoy_unusual = yoy_increase_ratio >= yoy_thresh

    rev_breach = rev_ratio is not None and rev_ratio >= rev_thresh
    nw_breach = nw_ratio is not None and nw_ratio >= nw_thresh
    if not (rev_breach or nw_breach):
        return None

    primary_ratio = max(r for r in (rev_ratio, nw_ratio) if r is not None)
    primary_thresh = rev_thresh if (rev_ratio is not None and rev_ratio == primary_ratio) else nw_thresh
    sev_score = _q_score(
        Decimal("60.00")
        + primary_ratio * Decimal("60.00")
        + (Decimal("10.00") if yoy_unusual else Decimal("0"))
    )
    sev_level: Step1SeverityLevel = "CRITICAL" if primary_ratio >= Decimal("0.25") else "HIGH"

    return Step1ForensicFlag(
        entity_id=record.entity_id,
        filing_id=record.filing_id,
        flag_type=FLAG_IN_RPT_EXPOSURE,
        market="IN",
        exchange=record.exchange,
        rule_id=rule.rule_id,
        rule_version=rule.rule_version,
        detector_version=rule.detector_version,
        category=rule.category,
        severity_score=sev_score,
        severity_level=sev_level,
        metric_value=_q6(primary_ratio),
        threshold_value=_q6(primary_thresh),
        metric_unit="RATIO",
        filed_at_utc=filed_utc,
        source_published_at=src_pub,
        source_timezone=record.source_timezone,
        next_exec_session_open_utc=exec_open,
        reporting_period_end=record.reporting_period_end,
        source_ref=clean_source_ref,
        source_record_id=record.source_record_id[:192],
        source_provider=record.source_provider,
        payload_sha256=record.payload_sha256,
        evidence=sanitize_evidence_details(
            {
                "basis": record.basis,
                "period_kind": record.period_kind,
                "is_cumulative": record.is_cumulative,
                "rpt_inr": str(rpt_inr),
                "total_revenue_inr": str(rev_inr) if rev_inr is not None else None,
                "net_worth_inr": str(nw_inr) if nw_inr is not None else None,
                "rpt_to_revenue_ratio": str(rev_ratio) if rev_ratio is not None else None,
                "rpt_to_net_worth_ratio": str(nw_ratio) if nw_ratio is not None else None,
                "yoy_increase_ratio": str(yoy_increase_ratio) if yoy_increase_ratio is not None else None,
                "yoy_unusual_increase": yoy_unusual,
                "raw_payload_reference": raw_ref,
            }
        ),
        evidence_summary=(
            f"RPT {record.basis} {record.period_kind} ratio {primary_ratio:.4f} >= {primary_thresh:.2f}"
        ),
        flag_status="ACTIVE",
    )


def evaluate_rpt_filings_and_inputs(
    filings: Sequence[IndiaFilingRecordLike],
    structured_inputs: Sequence[RptFinancialInput],
    rule: RuleConfigRecord,
    as_of_utc: datetime,
    db_session: Session | None = None,
) -> list[Step1ForensicFlag]:
    as_of = ensure_utc(as_of_utc)
    flags: list[Step1ForensicFlag] = []
    deduped = deduplicate_rpt_periods(structured_inputs, as_of)
    by_bucket: dict[tuple[UUID, str, str], list[RptFinancialInput]] = {}
    covered_source_ids: set[str] = set()
    for rec in deduped:
        covered_source_ids.add(rec.source_record_id)
        by_bucket.setdefault((rec.entity_id, rec.basis, rec.period_kind), []).append(rec)

    for bucket_records in by_bucket.values():
        ordered = sorted(bucket_records, key=lambda r: r.reporting_period_end)
        for rec in ordered:
            prior_candidates = [
                p
                for p in ordered
                if p.reporting_period_end.year == rec.reporting_period_end.year - 1
                and p.reporting_period_end.month == rec.reporting_period_end.month
            ]
            prior = prior_candidates[-1] if prior_candidates else None
            flag = evaluate_rpt_record(rec, rule, prior_year_record=prior, db_session=db_session)
            if flag is not None:
                flags.append(flag)

    for filing in filings:
        if filing.market != "IN":
            continue
        if filing.source_record_id in covered_source_ids:
            continue
        src_tz = filing.source_timezone or "Asia/Kolkata"
        filed_utc = ensure_utc(filing.published_at_utc)
        if filed_utc > as_of:
            continue
        _, _, _, combined = _extract_combined_text(filing.filing_type, filing.headline, filing.document_metadata)
        if not _RPT_FILING_RE.search(combined):
            continue
        meta = filing.document_metadata or {}
        basis: Literal["CONSOLIDATED", "STANDALONE"] = (
            "STANDALONE" if "standalone" in combined.lower() else "CONSOLIDATED"
        )
        period_end = filing.reporting_period_end or date(filed_utc.year, filed_utc.month, filed_utc.day)
        unavail = RptFinancialInput(
            entity_id=filing.entity_id,
            filing_id=filing.filing_id,
            exchange=filing.exchange,
            source_record_id=filing.source_record_id,
            source_provider=filing.source_provider,
            source_ref=(filing.source_url or filing.raw_payload_reference)[:512],
            payload_sha256=filing.payload_sha256,
            filed_at_utc=filed_utc,
            source_published_at=normalize_to_utc(filing.source_published_at, src_tz),
            source_timezone="Asia/Kolkata",
            reporting_period_end=period_end,
            basis=basis,
            period_kind="HALF_YEARLY",
            is_cumulative=True,
            machine_readable=False,
            unavailability_reason=(
                "NSE JSON RPT endpoint unavailable (404) and filing attachment is PDF-only / "
                f"unparsed XBRL (has_xbrl={bool(meta.get('has_xbrl', False))})."
            ),
        )
        flag = evaluate_rpt_record(unavail, rule, db_session=db_session)
        if flag is not None:
            flags.append(flag)
    return flags


def parse_nse_financial_xbrl(xml_bytes: bytes) -> dict[str, Decimal | None]:
    root = ET.fromstring(xml_bytes)
    pat_tags = {
        "ProfitLossForPeriod",
        "ProfitLossForThePeriod",
        "ProfitLossAfterTaxesMinorityInterestAndShareOfProfitLossOfAssociates",
    }
    rev_tags = {"RevenueFromOperations", "Income"}
    debt_ratio_tags = {"DebtEquityRatio"}
    borrowings_tags = {"Borrowings", "NonCurrentBorrowings", "CurrentBorrowings"}
    recv_tags = {"TradeReceivables", "CurrentTradeReceivables"}

    pat_val: Decimal | None = None
    rev_val: Decimal | None = None
    debt_ratio_val: Decimal | None = None
    borrowings_val: Decimal | None = None
    recv_val: Decimal | None = None

    for el in root.iter():
        tag = el.tag.split("}")[-1]
        ctx = el.attrib.get("contextRef", "")
        if ctx not in ("OneD", "OneI", "MainD", "MainI", ""):
            continue
        parsed = _parse_decimal(el.text)
        if parsed is None:
            continue
        if tag in pat_tags and pat_val is None:
            pat_val = parsed
        elif tag in rev_tags and rev_val is None:
            rev_val = parsed
        elif tag in debt_ratio_tags and debt_ratio_val is None:
            debt_ratio_val = parsed
        elif tag in borrowings_tags and borrowings_val is None:
            borrowings_val = parsed
        elif tag in recv_tags and recv_val is None:
            recv_val = parsed

    return {
        "pat_inr": pat_val,
        "revenue_inr": rev_val,
        "debt_equity_ratio": debt_ratio_val,
        "total_debt_inr": borrowings_val,
        "receivables_inr": recv_val,
    }


def parse_nse_financial_results_payload(
    rows: Sequence[Mapping[str, Any]],
    symbol: str,
    raw_payload_ref: str,
    payload_sha256: str,
    comparision_by_params: Mapping[str, Mapping[str, Any]] | None = None,
    xbrl_metrics_by_url: Mapping[str, Mapping[str, Decimal | None]] | None = None,
) -> list[FinancialResultPeriodRecord]:
    parsed: list[FinancialResultPeriodRecord] = []
    cmp_map = comparision_by_params or {}
    xbrl_map = xbrl_metrics_by_url or {}

    for item in rows:
        consol_raw = str(item.get("consolidated") or "").strip().lower()
        if consol_raw == "consolidated":
            basis: Literal["CONSOLIDATED", "STANDALONE"] = "CONSOLIDATED"
        elif consol_raw in ("non-consolidated", "standalone"):
            basis = "STANDALONE"
        else:
            continue

        from_dt = _parse_date_flexible(item.get("fromDate"))
        to_dt = _parse_date_flexible(item.get("toDate"))
        if from_dt is None or to_dt is None:
            continue

        ts_pair = (
            parse_indian_timestamp(item.get("exchdisstime"))
            or parse_indian_timestamp(item.get("broadCastDate"))
            or parse_indian_timestamp(item.get("filingDate"))
        )
        if ts_pair is None:
            continue
        src_ist, filed_utc = ts_pair

        cum_raw = str(item.get("cumulative") or "").strip().lower()
        is_cumulative = cum_raw == "cumulative"

        params_key = str(item.get("params") or "").strip()
        cmp_row = cmp_map.get(params_key, {})
        xbrl_url = str(item.get("xbrl") or "").strip()
        xbrl_row = xbrl_map.get(xbrl_url, {})

        pat_inr = xbrl_row.get("pat_inr")
        if pat_inr is None:
            pat_lakhs = _parse_decimal(
                cmp_row.get("re_net_profit")
                or cmp_row.get("re_con_pro_loss")
                or item.get("re_net_profit")
            )
            if pat_lakhs is not None:
                pat_inr = normalize_inr_amount(pat_lakhs, "LAKHS")

        rev_inr = xbrl_row.get("revenue_inr")
        if rev_inr is None:
            rev_lakhs = _parse_decimal(
                cmp_row.get("re_total_inc") or cmp_row.get("re_net_sale") or cmp_row.get("re_int_earned")
            )
            if rev_lakhs is not None:
                rev_inr = normalize_inr_amount(rev_lakhs, "LAKHS")

        debt_inr = xbrl_row.get("total_debt_inr")
        if debt_inr is None:
            debt_lakhs = _parse_decimal(cmp_row.get("re_borrowings") or cmp_row.get("re_debt"))
            if debt_lakhs is not None:
                debt_inr = normalize_inr_amount(debt_lakhs, "LAKHS")

        debt_eq = xbrl_row.get("debt_equity_ratio") or _parse_decimal(cmp_row.get("re_debt_eqt_rat"))
        recv_inr = xbrl_row.get("receivables_inr")

        seq_num = str(item.get("seqNumber") or params_key or f"{from_dt.isoformat()}_{to_dt.isoformat()}").strip()
        old_new = str(item.get("oldNewFlag") or "").strip().upper()
        is_restated = old_new in ("R", "REVISED", "RESTATED")
        metrics_fetched = bool(cmp_row or xbrl_row or item.get("re_net_profit") is not None)

        parsed.append(
            FinancialResultPeriodRecord(
                symbol=symbol.upper(),
                basis=basis,
                from_date=from_dt,
                to_date=to_dt,
                is_cumulative=is_cumulative,
                relating_to=str(item.get("relatingTo") or "").strip(),
                audited=str(item.get("audited") or "").strip(),
                filed_at_utc=filed_utc,
                source_published_at=src_ist,
                source_timezone="Asia/Kolkata",
                source_record_id=f"{symbol.upper()}:{seq_num}:{basis}",
                source_ref=(xbrl_url or raw_payload_ref)[:512],
                raw_payload_reference=raw_payload_ref,
                payload_sha256=payload_sha256,
                pat_inr=pat_inr,
                total_debt_inr=debt_inr,
                debt_equity_ratio=debt_eq,
                receivables_inr=recv_inr,
                revenue_inr=rev_inr,
                is_restated=is_restated,
                metrics_fetched=metrics_fetched,
            )
        )
    return parsed


def evaluate_standalone_consolidated_divergence(
    entity_id: UUID,
    exchange: str,
    records: Sequence[FinancialResultPeriodRecord],
    rule: RuleConfigRecord,
    as_of_utc: datetime,
    db_session: Session | None = None,
) -> list[Step1ForensicFlag]:
    as_of = ensure_utc(as_of_utc)
    pat_thresh = Decimal(str(rule.parameters.get("pat_divergence_threshold", "0.25")))
    debt_thresh = Decimal(str(rule.parameters.get("debt_divergence_threshold", "0.25")))
    recv_thresh = Decimal(str(rule.parameters.get("receivables_divergence_threshold", "0.25")))

    grouped: dict[tuple[date, date, bool, str], list[FinancialResultPeriodRecord]] = {}
    for rec in records:
        if ensure_utc(rec.filed_at_utc) <= as_of:
            grouped.setdefault((rec.from_date, rec.to_date, rec.is_cumulative, rec.basis), []).append(rec)

    latest_by_key: dict[tuple[date, date, bool, str], tuple[FinancialResultPeriodRecord, int]] = {}
    for key, bucket in grouped.items():
        ordered = sorted(bucket, key=lambda r: ensure_utc(r.filed_at_utc))
        latest_by_key[key] = (ordered[-1], len(ordered))

    period_keys = sorted(
        {(k[0], k[1], k[2]) for k in latest_by_key},
        key=lambda p: (p[1], p[0], p[2]),
    )

    flags: list[Step1ForensicFlag] = []
    history_pat_div: dict[tuple[date, date, bool], Decimal] = {}

    for from_dt, to_dt, is_cum in period_keys:
        consol_pair = latest_by_key.get((from_dt, to_dt, is_cum, "CONSOLIDATED"))
        stand_pair = latest_by_key.get((from_dt, to_dt, is_cum, "STANDALONE"))
        if consol_pair is None:
            continue

        consol, consol_revisions = consol_pair
        if stand_pair is None:
            exec_open = _map_exec_open(exchange, consol.filed_at_utc, db_session=db_session)
            flags.append(
                Step1ForensicFlag(
                    entity_id=entity_id,
                    filing_id=None,
                    flag_type=FLAG_IN_STANDALONE_CONSOLIDATED_DIVERGENCE,
                    market="IN",
                    exchange=exchange,
                    rule_id=rule.rule_id,
                    rule_version=rule.rule_version,
                    detector_version=rule.detector_version,
                    category=rule.category,
                    severity_score=Decimal("15.00"),
                    severity_level="LOW",
                    metric_value=None,
                    threshold_value=_q6(pat_thresh),
                    metric_unit="RATIO",
                    filed_at_utc=consol.filed_at_utc,
                    source_published_at=consol.source_published_at,
                    source_timezone="Asia/Kolkata",
                    next_exec_session_open_utc=exec_open,
                    reporting_period_end=to_dt,
                    source_ref=sanitize_source_ref(consol.source_ref, consol.raw_payload_reference),
                    source_record_id=f"{consol.source_record_id}:MISSING_STANDALONE"[:192],
                    source_provider="nse_india",
                    payload_sha256=consol.payload_sha256,
                    evidence=sanitize_evidence_details(
                        {
                            "from_date": from_dt.isoformat(),
                            "to_date": to_dt.isoformat(),
                            "is_cumulative": is_cum,
                            "consolidated_pat_inr": str(consol.pat_inr) if consol.pat_inr is not None else None,
                            "consolidated_revisions": consol_revisions,
                            "raw_payload_reference": consol.raw_payload_reference or consol.source_ref,
                            "reason": "Missing matching Standalone record for identical period.",
                        }
                    ),
                    evidence_summary=(
                        f"Standalone missing for {from_dt.isoformat()}..{to_dt.isoformat()} "
                        f"({consol.symbol}); divergence indeterminate."
                    ),
                    flag_status="INDETERMINATE",
                )
            )
            continue

        stand, stand_revisions = stand_pair
        anchor_rec = consol if consol.filed_at_utc >= stand.filed_at_utc else stand
        anchor_utc = anchor_rec.filed_at_utc
        exec_open = _map_exec_open(exchange, anchor_utc, db_session=db_session)

        if consol.pat_inr is None or stand.pat_inr is None:
            if not consol.metrics_fetched and not stand.metrics_fetched:
                continue
            flags.append(
                Step1ForensicFlag(
                    entity_id=entity_id,
                    filing_id=None,
                    flag_type=FLAG_IN_STANDALONE_CONSOLIDATED_DIVERGENCE,
                    market="IN",
                    exchange=exchange,
                    rule_id=rule.rule_id,
                    rule_version=rule.rule_version,
                    detector_version=rule.detector_version,
                    category=rule.category,
                    severity_score=Decimal("15.00"),
                    severity_level="LOW",
                    metric_value=None,
                    threshold_value=_q6(pat_thresh),
                    metric_unit="RATIO",
                    filed_at_utc=anchor_utc,
                    source_published_at=anchor_rec.source_published_at,
                    source_timezone="Asia/Kolkata",
                    next_exec_session_open_utc=exec_open,
                    reporting_period_end=to_dt,
                    source_ref=sanitize_source_ref(anchor_rec.source_ref, anchor_rec.raw_payload_reference),
                    source_record_id=f"{consol.symbol}:{from_dt.isoformat()}_{to_dt.isoformat()}:NO_PAT"[:192],
                    source_provider="nse_india",
                    payload_sha256=anchor_rec.payload_sha256,
                    evidence=sanitize_evidence_details(
                        {
                            "from_date": from_dt.isoformat(),
                            "to_date": to_dt.isoformat(),
                            "is_cumulative": is_cum,
                            "raw_payload_reference": anchor_rec.raw_payload_reference or anchor_rec.source_ref,
                            "reason": "PAT numeric value missing in Consolidated or Standalone payload.",
                        }
                    ),
                    evidence_summary=f"PAT missing for {from_dt.isoformat()}..{to_dt.isoformat()}; indeterminate.",
                    flag_status="INDETERMINATE",
                )
            )
            continue

        consol_pat = consol.pat_inr
        stand_pat = stand.pat_inr
        sign_divergent = (consol_pat < 0 < stand_pat) or (consol_pat > 0 > stand_pat)

        pat_div: Decimal | None = None
        if consol_pat != 0:
            pat_div = _q6(abs(consol_pat - stand_pat) / abs(consol_pat))

        debt_div: Decimal | None = None
        if consol.total_debt_inr is not None and stand.total_debt_inr is not None and consol.total_debt_inr > 0:
            debt_div = _q6(abs(consol.total_debt_inr - stand.total_debt_inr) / abs(consol.total_debt_inr))
        elif (
            consol.debt_equity_ratio is not None
            and stand.debt_equity_ratio is not None
            and consol.debt_equity_ratio > 0
        ):
            debt_div = _q6(abs(consol.debt_equity_ratio - stand.debt_equity_ratio) / abs(consol.debt_equity_ratio))

        recv_div: Decimal | None = None
        if consol.receivables_inr is not None and stand.receivables_inr is not None and consol.receivables_inr > 0:
            recv_div = _q6(abs(consol.receivables_inr - stand.receivables_inr) / abs(consol.receivables_inr))

        if consol_pat <= 0 and pat_div is None and debt_div is None and recv_div is None:
            flags.append(
                Step1ForensicFlag(
                    entity_id=entity_id,
                    filing_id=None,
                    flag_type=FLAG_IN_STANDALONE_CONSOLIDATED_DIVERGENCE,
                    market="IN",
                    exchange=exchange,
                    rule_id=rule.rule_id,
                    rule_version=rule.rule_version,
                    detector_version=rule.detector_version,
                    category=rule.category,
                    severity_score=Decimal("20.00"),
                    severity_level="LOW",
                    metric_value=None,
                    threshold_value=_q6(pat_thresh),
                    metric_unit="RATIO",
                    filed_at_utc=anchor_utc,
                    source_published_at=anchor_rec.source_published_at,
                    source_timezone="Asia/Kolkata",
                    next_exec_session_open_utc=exec_open,
                    reporting_period_end=to_dt,
                    source_ref=sanitize_source_ref(anchor_rec.source_ref, anchor_rec.raw_payload_reference),
                    source_record_id=f"{consol.symbol}:{from_dt.isoformat()}_{to_dt.isoformat()}:ZERO_PAT"[:192],
                    source_provider="nse_india",
                    payload_sha256=anchor_rec.payload_sha256,
                    evidence=sanitize_evidence_details(
                        {
                            "from_date": from_dt.isoformat(),
                            "to_date": to_dt.isoformat(),
                            "is_cumulative": is_cum,
                            "consolidated_pat_inr": str(consol_pat),
                            "standalone_pat_inr": str(stand_pat),
                            "consolidated_pat_non_positive": True,
                            "raw_payload_reference": anchor_rec.raw_payload_reference or anchor_rec.source_ref,
                            "reason": "Consolidated PAT == 0; ratio denominator undefined.",
                        }
                    ),
                    evidence_summary=f"Consolidated PAT == 0 for {to_dt.isoformat()}; divergence indeterminate.",
                    flag_status="INDETERMINATE",
                )
            )
            continue

        if pat_div is not None:
            history_pat_div[(from_dt, to_dt, is_cum)] = pat_div

        prior_q_divs = [
            v
            for (pf, pt, pc), v in history_pat_div.items()
            if pc == is_cum and pt < to_dt and (to_dt - pt).days <= 120
        ]
        yoy_divs = [
            v
            for (pf, pt, pc), v in history_pat_div.items()
            if pc == is_cum and pt.year == to_dt.year - 1 and pt.month == to_dt.month
        ]
        qoq_delta = _q6(pat_div - prior_q_divs[-1]) if (pat_div is not None and prior_q_divs) else None
        yoy_delta = _q6(pat_div - yoy_divs[-1]) if (pat_div is not None and yoy_divs) else None

        pat_breach = pat_div is not None and pat_div >= pat_thresh
        debt_breach = debt_div is not None and debt_div >= debt_thresh
        recv_breach = recv_div is not None and recv_div >= recv_thresh
        if not (pat_breach or debt_breach or recv_breach or sign_divergent):
            continue

        metric_candidates = [m for m in (pat_div, debt_div, recv_div) if m is not None]
        primary_metric = max(metric_candidates) if metric_candidates else Decimal("1.000000")
        sev_score = _q_score(
            Decimal("55.00")
            + min(Decimal("35.00"), primary_metric * Decimal("40.00"))
            + (Decimal("10.00") if sign_divergent else Decimal("0"))
        )
        sev_level: Step1SeverityLevel = (
            "CRITICAL" if (sign_divergent or primary_metric >= Decimal("0.75")) else "HIGH"
        )

        flags.append(
            Step1ForensicFlag(
                entity_id=entity_id,
                filing_id=None,
                flag_type=FLAG_IN_STANDALONE_CONSOLIDATED_DIVERGENCE,
                market="IN",
                exchange=exchange,
                rule_id=rule.rule_id,
                rule_version=rule.rule_version,
                detector_version=rule.detector_version,
                category=rule.category,
                severity_score=sev_score,
                severity_level=sev_level,
                metric_value=_q6(primary_metric),
                threshold_value=_q6(pat_thresh),
                metric_unit="RATIO",
                filed_at_utc=anchor_utc,
                source_published_at=anchor_rec.source_published_at,
                source_timezone="Asia/Kolkata",
                next_exec_session_open_utc=exec_open,
                reporting_period_end=to_dt,
                source_ref=sanitize_source_ref(anchor_rec.source_ref, anchor_rec.raw_payload_reference),
                source_record_id=(
                    f"{consol.symbol}:{from_dt.isoformat()}_{to_dt.isoformat()}:{'CUM' if is_cum else 'QTR'}"
                )[:192],
                source_provider="nse_india",
                payload_sha256=anchor_rec.payload_sha256,
                evidence=sanitize_evidence_details(
                    {
                        "from_date": from_dt.isoformat(),
                        "to_date": to_dt.isoformat(),
                        "is_cumulative": is_cum,
                        "consolidated_pat_inr": str(consol_pat),
                        "standalone_pat_inr": str(stand_pat),
                        "consolidated_pat_non_positive": consol_pat <= 0,
                        "sign_divergent": sign_divergent,
                        "pat_divergence_ratio": str(pat_div) if pat_div is not None else None,
                        "debt_divergence_ratio": str(debt_div) if debt_div is not None else None,
                        "receivables_divergence_ratio": str(recv_div) if recv_div is not None else None,
                        "qoq_divergence_delta": str(qoq_delta) if qoq_delta is not None else None,
                        "yoy_divergence_delta": str(yoy_delta) if yoy_delta is not None else None,
                        "consolidated_revisions": consol_revisions,
                        "standalone_revisions": stand_revisions,
                        "restated_statement": bool(
                            consol.is_restated or stand.is_restated or consol_revisions > 1 or stand_revisions > 1
                        ),
                        "raw_payload_reference": anchor_rec.raw_payload_reference or anchor_rec.source_ref,
                    }
                ),
                evidence_summary=(
                    f"Consolidated vs Standalone divergence ({from_dt.isoformat()}..{to_dt.isoformat()}): "
                    f"PAT ratio={pat_div if pat_div is not None else 'NA'}, sign_divergent={sign_divergent}"
                ),
                flag_status="ACTIVE",
            )
        )
    return flags


def parse_nse_shp_xbrl(xml_bytes: bytes) -> dict[str, Decimal | None]:
    root = ET.fromstring(xml_bytes)
    promoter_shares: Decimal | None = None
    promoter_pct: Decimal | None = None
    promoter_pledged: Decimal | None = None
    total_shares: Decimal | None = None

    for el in root.iter():
        tag = el.tag.split("}")[-1]
        ctx = el.attrib.get("contextRef", "")
        parsed = _parse_decimal(el.text)
        if parsed is None:
            continue
        if ctx in (
            "ShareholdingOfPromoterAndPromoterGroup_ContextI",
            "ShareholdingOfPromoterAndPromoterGroupI",
        ):
            if tag == "NumberOfShares" and promoter_shares is None:
                promoter_shares = parsed
            elif tag == "ShareholdingAsAPercentageOfTotalNumberOfShares" and promoter_pct is None:
                promoter_pct = parsed * Decimal("100") if parsed <= Decimal("1") else parsed
            elif tag in (
                "NumberOfSharesEncumberedUnderPledged",
                "NumberOfSharesEncumbered",
                "PledgedOrEncumberedNumberOfShares",
            ) and (
                promoter_pledged is None
                or tag in ("NumberOfSharesEncumberedUnderPledged", "PledgedOrEncumberedNumberOfShares")
            ):
                promoter_pledged = parsed
        elif (
            ctx in ("ShareholdingPattern_ContextI", "ShareholdingPatternI")
            and tag == "NumberOfShares"
            and total_shares is None
        ):
            total_shares = parsed

    return {
        "promoter_shares_held": promoter_shares,
        "promoter_holding_pct": promoter_pct,
        "promoter_shares_pledged": promoter_pledged,
        "total_issued_shares": total_shares,
    }


def build_promoter_pledge_observations(
    symbol: str,
    shp_rows: Sequence[Mapping[str, Any]],
    pledge_payload: Mapping[str, Any] | None,
    raw_payload_ref: str,
    payload_sha256: str,
    xbrl_metrics_by_url: Mapping[str, Mapping[str, Decimal | None]] | None = None,
) -> list[PromoterPledgeObservation]:
    observations: list[PromoterPledgeObservation] = []
    xbrl_map = xbrl_metrics_by_url or {}

    for row in shp_rows:
        q_end = _parse_date_flexible(row.get("date"))
        ts_pair = parse_indian_timestamp(row.get("broadcastDate")) or parse_indian_timestamp(row.get("systemDate"))
        if q_end is None or ts_pair is None:
            continue
        src_ist, filed_utc = ts_pair
        xbrl_url = str(row.get("xbrl") or "").strip()
        xbrl = xbrl_map.get(xbrl_url, {})

        promoter_shares = xbrl.get("promoter_shares_held")
        promoter_pledged = xbrl.get("promoter_shares_pledged")
        total_shares = xbrl.get("total_issued_shares")
        promoter_pct = xbrl.get("promoter_holding_pct") or _parse_decimal(row.get("pr_and_prgrp"))

        pledged_of_promoter: Decimal | None = None
        pledged_of_total: Decimal | None = None
        if promoter_shares is not None and promoter_shares > 0 and promoter_pledged is not None:
            pledged_of_promoter = _q6((promoter_pledged / promoter_shares) * Decimal("100"))
        if total_shares is not None and total_shares > 0 and promoter_pledged is not None:
            pledged_of_total = _q6((promoter_pledged / total_shares) * Decimal("100"))

        if total_shares is not None and total_shares > 0 and promoter_shares is not None and promoter_pct is None:
            promoter_pct = _q6((promoter_shares / total_shares) * Decimal("100"))

        rec_id = str(row.get("recordId") or q_end.isoformat()).strip()
        observations.append(
            PromoterPledgeObservation(
                symbol=symbol.upper(),
                quarter_end=q_end,
                filed_at_utc=filed_utc,
                source_published_at=src_ist,
                source_timezone="Asia/Kolkata",
                source_provider="nse_india_shp",
                source_record_id=f"{symbol.upper()}:SHP:{rec_id}:{q_end.isoformat()}",
                source_ref=(xbrl_url or raw_payload_ref)[:512],
                raw_payload_reference=raw_payload_ref,
                payload_sha256=payload_sha256,
                promoter_holding_pct=promoter_pct,
                promoter_shares_held=promoter_shares,
                promoter_shares_pledged=promoter_pledged,
                total_issued_shares=total_shares,
                pledged_pct_of_promoter_holding=pledged_of_promoter,
                pledged_pct_of_total_shares=pledged_of_total,
            )
        )

    if pledge_payload and isinstance(pledge_payload.get("data"), Sequence):
        for idx, prow in enumerate(pledge_payload["data"]):
            if not isinstance(prow, Mapping):
                continue
            q_end = _parse_date_flexible(prow.get("shp"))
            comp_dt = _parse_date_flexible(prow.get("compBroadcastDate"))
            if comp_dt is not None:
                src_ist = datetime.combine(comp_dt, dt_time(23, 59, 59), tzinfo=IST)
                ts_pair = (src_ist, src_ist.astimezone(UTC))
            else:
                ts_pair = parse_indian_timestamp(prow.get("compBroadcastDate")) or parse_indian_timestamp(
                    prow.get("broadcastDt")
                )
            if q_end is None or ts_pair is None:
                continue
            src_ist, filed_utc = ts_pair
            promoter_shares = _parse_decimal(prow.get("totPromoterHolding"))
            promoter_pledged = _parse_decimal(prow.get("totPromoterShares"))
            total_shares = _parse_decimal(prow.get("totIssuedShares"))
            promoter_pct = _parse_decimal(prow.get("percPromoterHolding"))

            pledged_of_promoter = _parse_decimal(prow.get("percPromoterShares"))
            if (
                pledged_of_promoter is None
                and promoter_shares is not None
                and promoter_shares > 0
                and promoter_pledged is not None
            ):
                pledged_of_promoter = _q6((promoter_pledged / promoter_shares) * Decimal("100"))

            pledged_of_total = _parse_decimal(prow.get("percTotShares"))
            if (
                pledged_of_total is None
                and total_shares is not None
                and total_shares > 0
                and promoter_pledged is not None
            ):
                pledged_of_total = _q6((promoter_pledged / total_shares) * Decimal("100"))

            observations.append(
                PromoterPledgeObservation(
                    symbol=symbol.upper(),
                    quarter_end=q_end,
                    filed_at_utc=filed_utc,
                    source_published_at=src_ist,
                    source_timezone="Asia/Kolkata",
                    source_provider="nse_india_pledgedata",
                    source_record_id=f"{symbol.upper()}:PLEDGE:{q_end.isoformat()}:{idx}",
                    source_ref=f"{NSE_PLEDGE_DATA_URL}?index=equities&symbol={symbol.upper()}"[:512],
                    raw_payload_reference=raw_payload_ref,
                    payload_sha256=payload_sha256,
                    promoter_holding_pct=promoter_pct,
                    promoter_shares_held=promoter_shares,
                    promoter_shares_pledged=promoter_pledged,
                    total_issued_shares=total_shares,
                    pledged_pct_of_promoter_holding=pledged_of_promoter,
                    pledged_pct_of_total_shares=pledged_of_total,
                )
            )
    return observations


def evaluate_promoter_pledge_spikes(
    entity_id: UUID,
    exchange: str,
    observations: Sequence[PromoterPledgeObservation],
    rule: RuleConfigRecord,
    as_of_utc: datetime,
    db_session: Session | None = None,
) -> list[Step1ForensicFlag]:
    as_of = ensure_utc(as_of_utc)
    qoq_thresh = Decimal(
        str(
            rule.parameters.get(
                "qoq_pledge_increase_pp_threshold",
                rule.parameters.get("qoq_increase_pp_threshold", "5.0"),
            )
        )
    )
    total_thresh = Decimal(
        str(
            rule.parameters.get(
                "total_pledged_pct_threshold",
                rule.parameters.get("total_pledge_pct_threshold", "25.0"),
            )
        )
    )

    by_quarter: dict[date, PromoterPledgeObservation] = {}
    for obs in observations:
        if ensure_utc(obs.filed_at_utc) > as_of:
            continue
        if obs.pledged_pct_of_promoter_holding is None:
            continue
        prev = by_quarter.get(obs.quarter_end)
        if prev is None:
            by_quarter[obs.quarter_end] = obs
            continue
        prev_is_shp = prev.source_provider == "nse_india_shp"
        curr_is_shp = obs.source_provider == "nse_india_shp"
        if (curr_is_shp and not prev_is_shp) or (
            curr_is_shp == prev_is_shp and ensure_utc(obs.filed_at_utc) > ensure_utc(prev.filed_at_utc)
        ):
            by_quarter[obs.quarter_end] = obs

    ordered = [by_quarter[q] for q in sorted(by_quarter)]
    flags: list[Step1ForensicFlag] = []
    history_pcts: list[Decimal] = []

    for idx, obs in enumerate(ordered):
        curr_pct = obs.pledged_pct_of_promoter_holding
        if curr_pct is None:
            continue
        prev_pct = ordered[idx - 1].pledged_pct_of_promoter_holding if idx > 0 else None
        qoq_delta = _q6(curr_pct - prev_pct) if prev_pct is not None else None
        baseline_mean = (
            _q6(sum(history_pcts) / Decimal(len(history_pcts)))
            if history_pcts
            else None
        )
        history_pcts.append(curr_pct)

        qoq_breach = qoq_delta is not None and qoq_delta >= qoq_thresh
        level_breach = curr_pct >= total_thresh
        if not (qoq_breach or level_breach):
            continue

        exec_open = _map_exec_open(exchange, obs.filed_at_utc, db_session=db_session)
        metric_val = qoq_delta if qoq_breach and qoq_delta is not None else curr_pct
        thresh_val = qoq_thresh if qoq_breach else total_thresh
        metric_unit = "PERCENTAGE_POINTS" if qoq_breach else "PERCENT_OF_PROMOTER_HOLDING"
        sev_score = _q_score(
            Decimal("60.00")
            + (curr_pct * Decimal("0.50"))
            + (qoq_delta * Decimal("2.00") if (qoq_delta is not None and qoq_delta > 0) else Decimal("0"))
        )
        sev_level: Step1SeverityLevel = "CRITICAL" if curr_pct >= Decimal("50.0") else "HIGH"

        flags.append(
            Step1ForensicFlag(
                entity_id=entity_id,
                filing_id=None,
                flag_type=FLAG_IN_PROMOTER_PLEDGE_SPIKE,
                market="IN",
                exchange=exchange,
                rule_id=rule.rule_id,
                rule_version=rule.rule_version,
                detector_version=rule.detector_version,
                category=rule.category,
                severity_score=sev_score,
                severity_level=sev_level,
                metric_value=_q6(metric_val),
                threshold_value=_q6(thresh_val),
                metric_unit=metric_unit,
                filed_at_utc=obs.filed_at_utc,
                source_published_at=obs.source_published_at,
                source_timezone="Asia/Kolkata",
                next_exec_session_open_utc=exec_open,
                reporting_period_end=obs.quarter_end,
                source_ref=sanitize_source_ref(obs.source_ref, obs.raw_payload_reference),
                source_record_id=obs.source_record_id[:192],
                source_provider=obs.source_provider,
                payload_sha256=obs.payload_sha256,
                evidence=sanitize_evidence_details(
                    {
                        "quarter_end": obs.quarter_end.isoformat(),
                        "promoter_holding_pct": str(obs.promoter_holding_pct)
                        if obs.promoter_holding_pct is not None
                        else None,
                        "promoter_shares_held": str(obs.promoter_shares_held)
                        if obs.promoter_shares_held is not None
                        else None,
                        "promoter_shares_pledged": str(obs.promoter_shares_pledged)
                        if obs.promoter_shares_pledged is not None
                        else None,
                        "total_issued_shares": str(obs.total_issued_shares)
                        if obs.total_issued_shares is not None
                        else None,
                        "pledged_pct_of_promoter_holding": str(curr_pct),
                        "pledged_pct_of_total_shares": str(obs.pledged_pct_of_total_shares)
                        if obs.pledged_pct_of_total_shares is not None
                        else None,
                        "prior_quarter_pledged_pct_of_promoter": str(prev_pct) if prev_pct is not None else None,
                        "qoq_change_pp": str(qoq_delta) if qoq_delta is not None else None,
                        "historical_baseline_mean_pct": str(baseline_mean) if baseline_mean is not None else None,
                        "triggered_by_qoq_spike": qoq_breach,
                        "triggered_by_total_level": level_breach,
                        "raw_payload_reference": obs.raw_payload_reference or obs.source_ref,
                    }
                ),
                evidence_summary=(
                    f"Promoter pledge {curr_pct:.2f}% of promoter shares "
                    f"(QoQ {qoq_delta:+.2f} pp) as of {obs.quarter_end.isoformat()}"
                    if qoq_delta is not None
                    else f"Promoter pledge {curr_pct:.2f}% of promoter shares as of {obs.quarter_end.isoformat()}"
                ),
                flag_status="ACTIVE",
            )
        )
    return flags


def _classify_sebi_order_metadata(
    title: str,
) -> tuple[
    str,
    str,
    Literal["ALLEGATION_SCN", "INTERIM_DIRECTION", "FINAL_ORDER", "DISMISSED"],
    str | None,
]:
    lowered = title.lower()
    matter_match = _MATTER_OF_RE.search(title)
    entity_name = " ".join(matter_match.group(1).split()).rstrip(":;,.- ") if matter_match else None

    if "dismiss" in lowered or "disposed of without" in lowered or "exemption order" in lowered:
        outcome: Literal["ALLEGATION_SCN", "INTERIM_DIRECTION", "FINAL_ORDER", "DISMISSED"] = "DISMISSED"
    elif "interim" in lowered or "ex-parte" in lowered or "ex parte" in lowered:
        outcome = "INTERIM_DIRECTION"
    elif "show cause" in lowered or "scn" in lowered:
        outcome = "ALLEGATION_SCN"
    else:
        outcome = "FINAL_ORDER"

    if "exemption" in lowered:
        order_type = "EXEMPTION_ORDER"
    elif "adjudication" in lowered:
        order_type = "ADJUDICATION_ORDER"
    elif "settlement" in lowered:
        order_type = "SETTLEMENT_ORDER"
    elif "confirmatory" in lowered:
        order_type = "CONFIRMATORY_ORDER"
    elif "interim" in lowered:
        order_type = "INTERIM_ORDER"
    elif "show cause" in lowered:
        order_type = "SHOW_CAUSE_NOTICE"
    else:
        order_type = "FINAL_ORDER"

    if "insider" in lowered or "pit" in lowered:
        violation = "INSIDER_TRADING_PIT"
    elif "pfutp" in lowered or "fraud" in lowered or "manipulation" in lowered:
        violation = "PFUTP_MARKET_MANIPULATION"
    elif "sast" in lowered or "takeover" in lowered:
        violation = "SAST_TAKEOVER"
    elif "lodr" in lowered or "disclosure" in lowered:
        violation = "LODR_DISCLOSURE"
    elif "exemption" in lowered:
        violation = "EXEMPTION"
    else:
        violation = "SECURITIES_ENFORCEMENT"

    return order_type, violation, outcome, entity_name


def _derive_sebi_order_id(link: str, title: str, order_date: date | None) -> str:
    slug_match = re.search(r"_(\d+)\.html?$", link)
    if slug_match:
        return f"SEBI:{slug_match.group(1)}"
    digest = hashlib.sha256(f"{link}|{title}|{order_date}".encode()).hexdigest()[:24]
    return f"SEBI:{digest}"


def parse_sebi_listing_html(
    html_text: str,
    raw_payload_ref: str,
    payload_sha256: str,
) -> list[SebiOrderRecord]:
    orders: list[SebiOrderRecord] = []
    seen_ids: set[str] = set()

    for tr_body in _SEBI_ORDER_TR_RE.findall(html_text):
        tds = _SEBI_TD_RE.findall(tr_body)
        if len(tds) < 2:
            continue
        date_text = html.unescape(_HTML_TAG_RE.sub(" ", tds[0])).strip()
        parsed_date = _parse_date_flexible(date_text)
        anchor_match = _SEBI_ANCHOR_RE.search(tds[1])
        if anchor_match is None:
            continue
        href = urljoin(SEBI_BASE_URL, html.unescape(anchor_match.group(1).strip()))
        title = " ".join(html.unescape(_HTML_TAG_RE.sub(" ", anchor_match.group(2))).split())
        if not title or parsed_date is None:
            continue

        pub_ist = datetime.combine(parsed_date, dt_time(23, 59, 59), tzinfo=IST)
        pub_utc = pub_ist.astimezone(UTC)
        order_id = _derive_sebi_order_id(href, title, parsed_date)
        if order_id in seen_ids:
            continue
        seen_ids.add(order_id)

        order_type, violation, outcome, entity_name = _classify_sebi_order_metadata(title)
        orders.append(
            SebiOrderRecord(
                order_id=order_id,
                title=title,
                entity_name=entity_name,
                order_date=parsed_date,
                publication_timestamp_utc=pub_utc,
                source_published_at=pub_ist,
                source_timezone="Asia/Kolkata",
                order_type=order_type,
                violation_category=violation,
                outcome_status=outcome,
                source_provider="sebi_orders",
                source_ref=href[:512] if href else raw_payload_ref[:512],
                raw_payload_reference=raw_payload_ref,
                payload_sha256=payload_sha256,
            )
        )
    return orders


def parse_sebi_rss_xml(
    xml_bytes: bytes,
    raw_payload_ref: str,
    payload_sha256: str,
) -> list[SebiOrderRecord]:
    root = ET.fromstring(xml_bytes)
    orders: list[SebiOrderRecord] = []
    seen_ids: set[str] = set()

    for item in root.findall("./channel/item"):
        title = " ".join((item.findtext("title") or "").split())
        link = (item.findtext("link") or "").strip()
        pub_raw = (item.findtext("pubDate") or "").strip()
        if not title or not link:
            continue
        lowered = title.lower()
        if not any(
            kw in lowered or kw in link.lower()
            for kw in ("order", "adjudication", "enforcement", "show cause", "settlement", "/enforcement/")
        ):
            continue

        pub_utc: datetime | None = None
        pub_ist: datetime | None = None
        order_date: date | None = None
        date_prefix = re.match(r"^(\d{1,2}\s+[A-Za-z]{3,9},?\s+\d{4})", pub_raw)
        if date_prefix:
            parsed_d = _parse_date_flexible(date_prefix.group(1).replace(",", ""))
            if parsed_d is not None:
                order_date = parsed_d
                pub_ist = datetime.combine(parsed_d, dt_time(23, 59, 59), tzinfo=IST)
                pub_utc = pub_ist.astimezone(UTC)
        if pub_utc is None or pub_ist is None:
            continue

        order_id = _derive_sebi_order_id(link, title, order_date)
        if order_id in seen_ids:
            continue
        seen_ids.add(order_id)
        order_type, violation, outcome, entity_name = _classify_sebi_order_metadata(title)
        orders.append(
            SebiOrderRecord(
                order_id=order_id,
                title=title,
                entity_name=entity_name,
                order_date=order_date,
                publication_timestamp_utc=pub_utc,
                source_published_at=pub_ist,
                source_timezone="Asia/Kolkata",
                order_type=order_type,
                violation_category=violation,
                outcome_status=outcome,
                source_provider="sebi_rss",
                source_ref=link[:512] if link else raw_payload_ref[:512],
                raw_payload_reference=raw_payload_ref,
                payload_sha256=payload_sha256,
            )
        )
    return orders


def _normalize_legal_name(name: str) -> str:
    cleaned = re.sub(r"[^a-z0-9\s]", " ", name.lower())
    expanded = re.sub(r"\bltd\b", "limited", cleaned)
    expanded = re.sub(r"\bpvt\b", "private", expanded)
    return " ".join(expanded.split())


def _normalize_company_stem(name: str) -> str:
    cleaned = re.sub(r"[^a-z0-9\s]", " ", name.lower())
    stripped = _LEGAL_SUFFIX_RE.sub(" ", cleaned)
    return " ".join(stripped.split())


def match_entity_conservatively(
    text: str,
    entities: Sequence[tuple[UUID, str, str, str | None]],
) -> tuple[UUID, str, str] | None:
    norm_text = _normalize_legal_name(text)
    padded_text = f" {norm_text} "

    for entity_id, legal_name, ticker, isin in entities:
        if isin and isin.upper() in text.upper():
            return entity_id, legal_name, "ISIN_EXACT"

        norm_full = _normalize_legal_name(legal_name)
        if len(norm_full) >= 6 and f" {norm_full} " in padded_text:
            return entity_id, legal_name, "LEGAL_NAME_EXACT"

        stem = _normalize_company_stem(legal_name)
        stem_tokens = stem.split()
        if len(stem_tokens) >= 2 and len(stem) >= 8 and f" {stem} " in padded_text:
            return entity_id, legal_name, "LEGAL_STEM_MULTI_TOKEN"

        clean_ticker = ticker.strip().upper()
        if len(clean_ticker) >= 6 and re.search(rf"\b{re.escape(clean_ticker)}\b", text):
            return entity_id, legal_name, "TICKER_EXACT"
    return None


def evaluate_sebi_orders_and_announcements(
    entities: Sequence[tuple[UUID, str, str, str | None, str]],
    sebi_orders: Sequence[SebiOrderRecord],
    filings: Sequence[IndiaFilingRecordLike],
    rule: RuleConfigRecord,
    as_of_utc: datetime,
    db_session: Session | None = None,
) -> list[Step1ForensicFlag]:
    as_of = ensure_utc(as_of_utc)
    flag_dismissed = bool(rule.parameters.get("flag_dismissed", False))
    flags: list[Step1ForensicFlag] = []

    match_pool = [(eid, lname, tkr, isin) for eid, lname, tkr, isin, _ in entities]
    exch_by_entity = {eid: exch for eid, _, _, _, exch in entities}

    for order in sebi_orders:
        pub_utc = ensure_utc(order.publication_timestamp_utc)
        if pub_utc > as_of:
            continue
        if order.outcome_status == "DISMISSED" and not flag_dismissed:
            continue
        search_text = f"{order.entity_name or ''} | {order.title}"
        matched = match_entity_conservatively(search_text, match_pool)
        if matched is None:
            continue
        entity_id, matched_name, match_method = matched
        exchange = exch_by_entity.get(entity_id, "XNSE")
        exec_open = _map_exec_open(exchange, pub_utc, db_session=db_session)
        sev_level: Step1SeverityLevel = (
            "CRITICAL"
            if order.outcome_status == "INTERIM_DIRECTION"
            else "HIGH"
            if order.outcome_status == "FINAL_ORDER"
            else "MEDIUM"
            if order.outcome_status == "ALLEGATION_SCN"
            else "LOW"
        )
        sev_score = (
            Decimal("90.00")
            if order.outcome_status == "INTERIM_DIRECTION"
            else Decimal("85.00")
            if order.outcome_status == "FINAL_ORDER"
            else Decimal("70.00")
            if order.outcome_status == "ALLEGATION_SCN"
            else Decimal("20.00")
        )
        flags.append(
            Step1ForensicFlag(
                entity_id=entity_id,
                filing_id=None,
                flag_type=FLAG_IN_SEBI_ORDER,
                market="IN",
                exchange=exchange,
                rule_id=rule.rule_id,
                rule_version=rule.rule_version,
                detector_version=rule.detector_version,
                category=rule.category,
                severity_score=sev_score,
                severity_level=sev_level,
                metric_value=None,
                threshold_value=None,
                metric_unit=None,
                filed_at_utc=pub_utc,
                source_published_at=order.source_published_at,
                source_timezone="Asia/Kolkata",
                next_exec_session_open_utc=exec_open,
                reporting_period_end=order.order_date,
                source_ref=sanitize_source_ref(order.source_ref, order.raw_payload_reference),
                source_record_id=order.order_id[:192],
                source_provider=order.source_provider,
                payload_sha256=order.payload_sha256,
                evidence=sanitize_evidence_details(
                    {
                        "order_id": order.order_id,
                        "entity_name": order.entity_name or matched_name,
                        "matched_entity_name": matched_name,
                        "match_method": match_method,
                        "order_type": order.order_type,
                        "order_date": order.order_date.isoformat() if order.order_date else None,
                        "publication_timestamp_ist": pub_utc.astimezone(IST).isoformat(),
                        "violation_category": order.violation_category,
                        "outcome_status": order.outcome_status,
                        "title": order.title[:400],
                        "raw_payload_reference": order.raw_payload_reference or order.source_ref,
                    }
                ),
                evidence_summary=f"SEBI {order.order_type} ({order.outcome_status}): {order.title[:300]}",
                flag_status="ACTIVE" if order.outcome_status != "DISMISSED" else "CLEARED",
            )
        )

    for filing in filings:
        if filing.market != "IN":
            continue
        src_tz = filing.source_timezone or "Asia/Kolkata"
        filed_utc = ensure_utc(filing.published_at_utc)
        if filed_utc > as_of:
            continue
        ft, _, hd, combined = _extract_combined_text(filing.filing_type, filing.headline, filing.document_metadata)
        url_text = filing.source_url or ""
        full_text = f"{combined} | {url_text}"
        scrubbed_text = _SEBI_REG_CITATION_RE.sub(" ", full_text)
        if _NON_SEBI_ACTION_RE.search(scrubbed_text) and not _SEBI_ENFORCEMENT_ACTION_RE.search(scrubbed_text):
            continue
        if not _SEBI_ENFORCEMENT_ACTION_RE.search(scrubbed_text):
            continue
        scrubbed_lower = scrubbed_text.lower()
        if not (
            _ACTION_TAKEN_TYPE_RE.search(ft)
            or "order" in scrubbed_lower
            or "show cause" in scrubbed_lower
            or "adjudicat" in scrubbed_lower
        ):
            continue

        exec_open = ensure_utc(filing.next_exec_session_open_utc)
        if exec_open < filed_utc:
            exec_open = _map_exec_open(filing.exchange, filed_utc, db_session=db_session)
        order_type, violation, outcome, _ = _classify_sebi_order_metadata(full_text)
        if outcome == "DISMISSED" and not flag_dismissed:
            continue

        flags.append(
            Step1ForensicFlag(
                entity_id=filing.entity_id,
                filing_id=filing.filing_id,
                flag_type=FLAG_IN_SEBI_ORDER,
                market="IN",
                exchange=filing.exchange,
                rule_id=rule.rule_id,
                rule_version=rule.rule_version,
                detector_version=rule.detector_version,
                category=rule.category,
                severity_score=Decimal("80.00"),
                severity_level="HIGH",
                metric_value=None,
                threshold_value=None,
                metric_unit=None,
                filed_at_utc=filed_utc,
                source_published_at=normalize_to_utc(filing.source_published_at, src_tz),
                source_timezone="Asia/Kolkata",
                next_exec_session_open_utc=exec_open,
                reporting_period_end=filing.reporting_period_end,
                source_ref=(filing.source_url or filing.raw_payload_reference)[:512],
                source_record_id=filing.source_record_id[:192],
                source_provider=filing.source_provider,
                payload_sha256=filing.payload_sha256,
                evidence={
                    "order_id": filing.source_record_id,
                    "entity_name": None,
                    "order_type": order_type,
                    "order_date": filed_utc.astimezone(IST).date().isoformat(),
                    "publication_timestamp_ist": filed_utc.astimezone(IST).isoformat(),
                    "violation_category": violation,
                    "outcome_status": outcome,
                    "headline": (hd or ft)[:400],
                    "raw_payload_reference": filing.raw_payload_reference,
                },
                evidence_summary=f"Exchange Reg 30 SEBI order disclosure ({outcome}): {(hd or ft)[:300]}",
                flag_status="ACTIVE",
            )
        )
    return flags


class IndiaForensicLiveClient:
    def __init__(
        self,
        payload_store: RawPayloadStore | None = None,
        rate_limiter: ConfigurableRateLimiter | TokenBucketRateLimiter | None = None,
        retry_config: RetryConfig | None = None,
        timeout_seconds: float = 30.0,
        nse_client: _HttpSessionProtocol | None = None,
        sebi_client: httpx.Client | None = None,
    ) -> None:
        self.payload_store = payload_store
        self.rate_limiter = rate_limiter or ConfigurableRateLimiter(requests_per_second=2.0, burst_capacity=1)
        self.retry_config = retry_config or RetryConfig(max_attempts=3, base_delay_seconds=0.5, max_delay_seconds=15.0)
        self.timeout_seconds = timeout_seconds
        self._nse_client = nse_client
        self._sebi_client = sebi_client

    def _warm_up_nse(self, session: _HttpSessionProtocol) -> None:
        headers = {**DEFAULT_BROWSER_HEADERS, "Accept": "text/html,application/xhtml+xml,*/*"}
        resp = _get_with_retry(
            session,
            NSE_HOME_URL,
            retry_config=self.retry_config,
            rate_limiter=self.rate_limiter,
            headers=headers,
            timeout_seconds=self.timeout_seconds,
        )
        if resp.status_code in (401, 403):
            raise RetryableHttpError(resp.status_code, f"NSE warm-up returned HTTP {resp.status_code}")

    def fetch_financial_results(
        self,
        symbol: str,
        max_comparision_calls: int = 16,
        fetch_xbrl: bool = False,
    ) -> list[FinancialResultPeriodRecord]:
        session = self._nse_client or _create_browser_session(self.timeout_seconds)
        close_session = self._nse_client is None
        try:
            self._warm_up_nse(session)
            headers = {**DEFAULT_BROWSER_HEADERS, "Referer": f"{NSE_HOME_URL}/"}
            resp = _get_with_retry(
                session,
                NSE_FIN_RESULTS_URL,
                retry_config=self.retry_config,
                rate_limiter=self.rate_limiter,
                params={"index": "equities", "symbol": symbol.upper(), "period": "Quarterly"},
                headers=headers,
                timeout_seconds=self.timeout_seconds,
            )
            if resp.status_code >= 400:
                return []
            raw_data = resp.json()
            if not isinstance(raw_data, list):
                return []
            ref, sha = _save_raw_json(
                self.payload_store,
                "nse_india",
                f"financial_results_{symbol.upper()}",
                raw_data,
                f"{NSE_FIN_RESULTS_URL}?index=equities&symbol={symbol.upper()}&period=Quarterly",
            )

            cmp_by_params: dict[str, Mapping[str, Any]] = {}
            xbrl_by_url: dict[str, Mapping[str, Decimal | None]] = {}
            calls_done = 0
            for item in raw_data:
                if calls_done >= max_comparision_calls:
                    break
                params_key = str(item.get("params") or "").strip()
                if params_key and params_key not in cmp_by_params:
                    try:
                        c_resp = _get_with_retry(
                            session,
                            NSE_RESULTS_COMPARISION_URL,
                            retry_config=self.retry_config,
                            rate_limiter=self.rate_limiter,
                            params={"index": "equities", "symbol": symbol.upper(), "params": params_key},
                            headers=headers,
                            timeout_seconds=self.timeout_seconds,
                        )
                    except RetryableHttpError:
                        c_resp = None
                    calls_done += 1
                    if c_resp is not None and c_resp.status_code == 200:
                        c_json = c_resp.json()
                        res_list = c_json.get("resCmpData") if isinstance(c_json, Mapping) else None
                        if isinstance(res_list, list) and res_list and isinstance(res_list[0], Mapping):
                            cmp_by_params[params_key] = res_list[0]
                            _save_raw_json(
                                self.payload_store,
                                "nse_india",
                                f"results_cmp_{symbol.upper()}",
                                c_json,
                                f"{NSE_RESULTS_COMPARISION_URL}?symbol={symbol.upper()}&params={params_key}",
                            )

                xbrl_url = str(item.get("xbrl") or "").strip()
                if fetch_xbrl and xbrl_url.lower().endswith(".xml") and xbrl_url not in xbrl_by_url:
                    try:
                        x_resp = _get_with_retry(
                            session,
                            xbrl_url,
                            retry_config=self.retry_config,
                            rate_limiter=self.rate_limiter,
                            headers={**headers, "Accept": "application/xml,text/xml,*/*"},
                            timeout_seconds=self.timeout_seconds,
                        )
                    except RetryableHttpError:
                        x_resp = None
                    if x_resp is not None and x_resp.status_code == 200:
                        _save_raw_bytes(
                            self.payload_store,
                            "nse_archives",
                            f"fin_xbrl_{symbol.upper()}",
                            x_resp.content,
                            "xml",
                            xbrl_url,
                        )
                        with contextlib.suppress(ET.ParseError):
                            xbrl_by_url[xbrl_url] = parse_nse_financial_xbrl(x_resp.content)

            return parse_nse_financial_results_payload(
                raw_data,
                symbol=symbol,
                raw_payload_ref=ref,
                payload_sha256=sha,
                comparision_by_params=cmp_by_params,
                xbrl_metrics_by_url=xbrl_by_url,
            )
        finally:
            if close_session:
                session.close()

    def fetch_promoter_pledge_observations(
        self,
        symbol: str,
        max_xbrl_quarters: int = 8,
    ) -> list[PromoterPledgeObservation]:
        session = self._nse_client or _create_browser_session(self.timeout_seconds)
        close_session = self._nse_client is None
        try:
            self._warm_up_nse(session)
            headers = {**DEFAULT_BROWSER_HEADERS, "Referer": f"{NSE_HOME_URL}/"}
            shp_resp = _get_with_retry(
                session,
                NSE_SHP_MASTER_URL,
                retry_config=self.retry_config,
                rate_limiter=self.rate_limiter,
                params={"index": "equities", "symbol": symbol.upper()},
                headers=headers,
                timeout_seconds=self.timeout_seconds,
            )
            shp_rows: list[Mapping[str, Any]] = []
            shp_ref = f"{NSE_SHP_MASTER_URL}?index=equities&symbol={symbol.upper()}"
            shp_sha = hashlib.sha256(b"[]").hexdigest()
            xbrl_map: dict[str, Mapping[str, Decimal | None]] = {}

            if shp_resp.status_code == 200:
                shp_json = shp_resp.json()
                if isinstance(shp_json, list):
                    shp_rows = [r for r in shp_json if isinstance(r, Mapping)]
                    shp_ref, shp_sha = _save_raw_json(
                        self.payload_store,
                        "nse_india",
                        f"shp_master_{symbol.upper()}",
                        shp_rows,
                        shp_ref,
                    )
                    for row in shp_rows[:max_xbrl_quarters]:
                        xurl = str(row.get("xbrl") or "").strip()
                        if not xurl.lower().endswith(".xml") or xurl in xbrl_map:
                            continue
                        try:
                            x_resp = _get_with_retry(
                                session,
                                xurl,
                                retry_config=self.retry_config,
                                rate_limiter=self.rate_limiter,
                                headers={**headers, "Accept": "application/xml,text/xml,*/*"},
                                timeout_seconds=self.timeout_seconds,
                            )
                        except RetryableHttpError:
                            x_resp = None
                        if x_resp is not None and x_resp.status_code == 200:
                            _save_raw_bytes(
                                self.payload_store,
                                "nse_archives",
                                f"shp_xbrl_{symbol.upper()}",
                                x_resp.content,
                                "xml",
                                xurl,
                            )
                            with contextlib.suppress(ET.ParseError):
                                xbrl_map[xurl] = parse_nse_shp_xbrl(x_resp.content)

            pl_resp = _get_with_retry(
                session,
                NSE_PLEDGE_DATA_URL,
                retry_config=self.retry_config,
                rate_limiter=self.rate_limiter,
                params={"index": "equities", "symbol": symbol.upper()},
                headers=headers,
                timeout_seconds=self.timeout_seconds,
            )
            pledge_payload: Mapping[str, Any] | None = None
            out_ref = shp_ref
            out_sha = shp_sha
            if pl_resp.status_code == 200:
                pl_json = pl_resp.json()
                if isinstance(pl_json, Mapping):
                    pledge_payload = pl_json
                    out_ref, out_sha = _save_raw_json(
                        self.payload_store,
                        "nse_india",
                        f"pledge_data_{symbol.upper()}",
                        pl_json,
                        f"{NSE_PLEDGE_DATA_URL}?index=equities&symbol={symbol.upper()}",
                    )

            return build_promoter_pledge_observations(
                symbol=symbol,
                shp_rows=shp_rows,
                pledge_payload=pledge_payload,
                raw_payload_ref=out_ref,
                payload_sha256=out_sha,
                xbrl_metrics_by_url=xbrl_map,
            )
        finally:
            if close_session:
                session.close()

    def fetch_sebi_orders(self) -> list[SebiOrderRecord]:
        client = self._sebi_client or httpx.Client(
            timeout=self.timeout_seconds,
            follow_redirects=True,
            headers={"User-Agent": DEFAULT_BROWSER_HEADERS["User-Agent"]},
        )
        close_client = self._sebi_client is None
        orders: list[SebiOrderRecord] = []
        seen_ids: set[str] = set()
        try:
            listing_resp = client.get(SEBI_ORDERS_LISTING_URL)
            if listing_resp.status_code == 200:
                ref, sha = _save_raw_bytes(
                    self.payload_store,
                    "sebi_gov",
                    "adjudication_orders",
                    listing_resp.content,
                    "html",
                    SEBI_ORDERS_LISTING_URL,
                )
                for rec in parse_sebi_listing_html(listing_resp.text, ref, sha):
                    if rec.order_id not in seen_ids:
                        seen_ids.add(rec.order_id)
                        orders.append(rec)

            rss_resp = client.get(SEBI_RSS_URL)
            if rss_resp.status_code == 200:
                ref, sha = _save_raw_bytes(
                    self.payload_store,
                    "sebi_gov",
                    "sebi_rss",
                    rss_resp.content,
                    "xml",
                    SEBI_RSS_URL,
                )
                try:
                    for rec in parse_sebi_rss_xml(rss_resp.content, ref, sha):
                        if rec.order_id not in seen_ids:
                            seen_ids.add(rec.order_id)
                            orders.append(rec)
                except ET.ParseError:
                    pass
            return orders
        finally:
            if close_client:
                client.close()


def run_india_step1_detection(
    session: Session,
    as_of_utc: datetime | None = None,
    rules: Sequence[RuleConfigRecord] | Mapping[str, RuleConfigRecord] | None = None,
    payload_store: RawPayloadStore | None = None,
    include_live_feeds: bool = False,
    live_client: IndiaForensicLiveClient | None = None,
    rpt_inputs: Sequence[RptFinancialInput] = (),
    persist: bool = False,
) -> Step1DetectorReport:
    as_of = ensure_utc(as_of_utc) if as_of_utc is not None else datetime.now(UTC)
    rule_map = _build_rule_lookup(rules, as_of)
    store = payload_store or RawPayloadStore(Path("data/raw"))
    client = live_client or IndiaForensicLiveClient(payload_store=store)

    entities = (
        session.execute(
            select(Entity)
            .where(and_(Entity.primary_country == "IN", Entity.entity_type == "EQUITY"))
            .order_by(Entity.legal_name.asc(), Entity.entity_id.asc())
        )
        .scalars()
        .all()
    )

    entity_tuples: list[tuple[UUID, str, str, str | None, str]] = []
    entity_tickers: dict[UUID, tuple[str, str]] = {}
    for ent in entities:
        tkr, exch = resolve_historical_entity_ticker(session, ent.entity_id, as_of)
        entity_tuples.append((ent.entity_id, ent.legal_name, tkr, ent.isin, exch))
        entity_tickers[ent.entity_id] = (tkr, exch)

    all_filings = list(
        session.execute(
            select(Filing)
            .where(and_(Filing.market == "IN", Filing.published_at_utc <= as_of))
            .order_by(Filing.published_at_utc.asc(), Filing.source_record_id.asc())
        )
        .scalars()
        .all()
    )
    filings_by_entity: dict[UUID, list[Filing]] = {}
    for f in all_filings:
        filings_by_entity.setdefault(f.entity_id, []).append(f)

    rpt_by_entity: dict[UUID, list[RptFinancialInput]] = {}
    for rpt in rpt_inputs:
        rpt_by_entity.setdefault(rpt.entity_id, []).append(rpt)

    flags: list[Step1ForensicFlag] = []
    diagnostics: list[dict[str, Any]] = []

    auditor_rule = rule_map.get(FLAG_IN_AUDITOR_RESIGNATION)
    rpt_rule = rule_map.get(FLAG_IN_RPT_EXPOSURE)
    div_rule = rule_map.get(FLAG_IN_STANDALONE_CONSOLIDATED_DIVERGENCE)
    pledge_rule = rule_map.get(FLAG_IN_PROMOTER_PLEDGE_SPIKE)
    sebi_rule = rule_map.get(FLAG_IN_SEBI_ORDER)

    for ent in entities:
        ent_filings = filings_by_entity.get(ent.entity_id, [])
        ticker, exchange = entity_tickers[ent.entity_id]
        if auditor_rule is not None:
            flags.extend(evaluate_auditor_resignation_filings(ent_filings, auditor_rule, as_of, db_session=session))
        if rpt_rule is not None:
            flags.extend(
                evaluate_rpt_filings_and_inputs(
                    ent_filings,
                    rpt_by_entity.get(ent.entity_id, ()),
                    rpt_rule,
                    as_of,
                    db_session=session,
                )
            )
        if include_live_feeds and ent.status in ("ACTIVE", "RECONSTRUCTED") and not ticker.startswith("^"):
            if div_rule is not None:
                try:
                    fin_records = client.fetch_financial_results(ticker)
                    flags.extend(
                        evaluate_standalone_consolidated_divergence(
                            ent.entity_id, exchange, fin_records, div_rule, as_of, db_session=session
                        )
                    )
                except Exception as exc:
                    diagnostics.append(
                        {
                            "entity": ticker,
                            "detector": FLAG_IN_STANDALONE_CONSOLIDATED_DIVERGENCE,
                            "error": str(exc),
                        }
                    )
            if pledge_rule is not None:
                try:
                    pledge_obs = client.fetch_promoter_pledge_observations(ticker)
                    flags.extend(
                        evaluate_promoter_pledge_spikes(
                            ent.entity_id, exchange, pledge_obs, pledge_rule, as_of, db_session=session
                        )
                    )
                except Exception as exc:
                    diagnostics.append({"entity": ticker, "detector": FLAG_IN_PROMOTER_PLEDGE_SPIKE, "error": str(exc)})

    sebi_orders: list[SebiOrderRecord] = []
    if include_live_feeds and sebi_rule is not None:
        try:
            sebi_orders = client.fetch_sebi_orders()
        except Exception as exc:
            diagnostics.append({"detector": FLAG_IN_SEBI_ORDER, "error": str(exc)})

    if sebi_rule is not None:
        flags.extend(
            evaluate_sebi_orders_and_announcements(
                entity_tuples,
                sebi_orders,
                all_filings,
                sebi_rule,
                as_of,
                db_session=session,
            )
        )

    if persist:
        active_rules = list(rule_map.values())
        if active_rules:
            sync_step1_rule_versions(session, active_rules)
        if flags:
            upsert_step1_forensic_flags(session, flags, verified_at_utc=as_of)

    return Step1DetectorReport(
        worker_name="india_forensic_worker",
        market="IN",
        entities_evaluated=len(entities),
        flags=flags,
        diagnostics=diagnostics,
    )
