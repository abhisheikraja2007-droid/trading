import re
from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime
from decimal import ROUND_HALF_UP, Decimal
from typing import Any, Literal, Protocol, runtime_checkable
from uuid import UUID
from zoneinfo import ZoneInfo

from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import and_, select
from sqlalchemy.orm import Session

from pit_research.calendars import map_to_next_exec_session
from pit_research.db.models import Entity, Filing, SecurityIdentifier
from pit_research.db.temporal import (
    OPEN_ENDED_VALID_TO,
    ensure_utc,
    is_valid_at,
    normalize_to_utc,
)
from pit_research.ingestion.contracts import EntityTarget
from pit_research.phase2.contracts import (
    DetectionStatus,
    ForensicDetectorResult,
    ForensicFlagCandidate,
    ForensicRuleSpec,
)
from pit_research.phase2.repositories import (
    upsert_forensic_flags,
    upsert_forensic_rule_versions,
)

IST = ZoneInfo("Asia/Kolkata")
INDIA_RULE_VALID_FROM = datetime(2020, 1, 1, tzinfo=UTC)
INDIA_RULE_VERSION = "v1.0.0"

RULE_IN_AUDITOR_RESIGNATION_QUALIFIED = "IN_AUDITOR_RESIGNATION_QUALIFIED"
RULE_IN_SEBI_REG33_LATE_RESULTS = "IN_SEBI_REG33_LATE_RESULTS"
RULE_IN_PROMOTER_PLEDGE_SAST = "IN_PROMOTER_PLEDGE_SAST"
RULE_IN_CREDIT_RATING_DISTRESS = "IN_CREDIT_RATING_DISTRESS"
RULE_IN_GOVERNANCE_KMP_TURNOVER = "IN_GOVERNANCE_KMP_TURNOVER"

_SCORE_QUANT = Decimal("0.000001")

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

_AUDITOR_RESIGNATION_RE = re.compile(
    r"(?:\b(?:resignation|resigned|stepped\s+down|stepping\s+down|vacation\s+of\s+office|cessation)"
    r"\s+(?:of\s+)?(?:the\s+)?(?:statutory\s+)?auditor(?:s)?\b|"
    r"\b(?:statutory\s+)?auditor(?:s)?\s+(?:has|have)?\s*(?:resigned|stepped\s+down|vacated)\b)",
    re.IGNORECASE,
)
_AUDITOR_OPINION_RE = re.compile(
    r"\b(?:modified\s+opinion|qualified\s+opinion|adverse\s+opinion|disclaimer\s+of\s+opinion|"
    r"statement\s+on\s+impact\s+of\s+audit\s+qualifications?|audit\s+qualifications?|"
    r"material\s+uncertainty\s+related\s+to\s+going\s+concern)\b",
    re.IGNORECASE,
)
_CHANGE_IN_AUDITOR_RE = re.compile(
    r"\b(?:change\s+in\s+auditors?|resignation\s+of\s+statutory\s+auditors?|cessation\s+of\s+statutory\s+auditors?)\b",
    re.IGNORECASE,
)

_RESULTS_EXCLUDE_RE = re.compile(
    r"\b(?:audio\s+recording|earnings\s+call|conference\s+call|investor\s+presentation|"
    r"analyst(?:/institutional\s+investor)?\s+meet|newspaper\s+(?:publication|advertisement)|"
    r"trading\s+window)\b",
    re.IGNORECASE,
)
_RESULTS_INCLUDE_RE = re.compile(
    r"\b(?:financial\s+results?|integrated\s+filing[\s-]+financial|reg(?:ulation)?\.?\s*33|"
    r"limited\s+review\s+report|audited\s+(?:standalone|consolidated)\s+results?|"
    r"unaudited\s+(?:standalone|consolidated)\s+results?)\b",
    re.IGNORECASE,
)
_REG33_EXPLICIT_DELAY_RE = re.compile(
    r"\b(?:delay|delayed|non[\s-]+submission|unable\s+to\s+submit|extension\s+of\s+time(?:\s+for\s+submission)?)\b"
    r".{0,80}\b(?:financial\s+results?|reg(?:ulation)?\.?\s*33)\b",
    re.IGNORECASE,
)
_ENDED_ANCHOR_RE = re.compile(
    r"\b(?:quarter|half[\s-]+year|nine[\s-]+months|financial\s+year|year|period|q[1-4]|fy)\b"
    r".{0,60}?\bended(?:\s+on)?\s+([^\n;()]+)",
    re.IGNORECASE,
)
_ANNUAL_PERIOD_RE = re.compile(
    r"(?:(?<!half[\s-])(?<!half)\byear\s+ended\b|\bannual\s+(?:audited\s+)?financial\s+results?\b|"
    r"\bfull\s+year\b|\b(?:12|twelve)\s+months\s+ended\b)",
    re.IGNORECASE,
)
_DATE_DMY_MONTH_RE = re.compile(
    r"^(\d{1,2})(?:st|nd|rd|th)?[\s,-]+([a-zA-Z]+)[\s,.-]+(\d{4})\b",
    re.IGNORECASE,
)
_DATE_MONTH_DY_RE = re.compile(
    r"^([a-zA-Z]+)\s+(\d{1,2})(?:st|nd|rd|th)?[\s,]+(\d{4})\b",
    re.IGNORECASE,
)
_DATE_NUMERIC_DMY_RE = re.compile(r"^(\d{1,2})[./-](\d{1,2})[./-](\d{4})\b")
_DATE_ISO_RE = re.compile(r"^(\d{4})-(\d{2})-(\d{2})\b")

_TRADING_WINDOW_RE = re.compile(r"\bclosure\s+of\s+trading\s+window\b", re.IGNORECASE)
_PLEDGE_INVOCATION_RE = re.compile(
    r"\b(?:invocation\s+of\s+pledge|pledge\s+invoked|invoked\s+pledge|shares\s+invoked|"
    r"forced\s+sale\s+of\s+pledged|invocation\s+of\s+encumbrance)\b",
    re.IGNORECASE,
)
_REG31_PLEDGE_RE = re.compile(
    r"\breg(?:ulation)?\.?\s*31\s*\(\s*[123]\s*\)|31\s*\(\s*1\s*\)\s*(?:and|&|/)\s*31\s*\(\s*2\s*\)",
    re.IGNORECASE,
)
_PLEDGE_ENCUMBRANCE_RE = re.compile(
    r"\b(?:pledge|pledged|encumbrance|encumbered|creation\s+of\s+pledge|release\s+of\s+pledge|"
    r"non[\s-]+disposal\s+undertaking)\b",
    re.IGNORECASE,
)
_SAST_CONTEXT_RE = re.compile(
    r"\b(?:sast|takeover\s+regulations?|reg(?:ulation)?\.?\s*29\s*\(\s*[12]\s*\))\b",
    re.IGNORECASE,
)
_SAST_DISTRESS_RE = re.compile(
    r"\b(?:pledge|encumbrance|invocat|distress|default|lender|debenture\s+trustee|"
    r"security\s+trustee|margin\s+call|enforcement\s+of\s+security)\b",
    re.IGNORECASE,
)

_RATING_DEFAULT_RE = re.compile(
    r"(?:\b(?:CARE|ICRA|CRISIL|IND|BWR|ACUITE|BRICKWORK)\s+D\b|\bdefault\s+rating\b|"
    r"\bdowngraded\s+to\s+['\"]?D['\"]?\b|\brated\s+['\"]?D['\"]?\b)",
    re.IGNORECASE,
)
_INSOLVENCY_NCLT_RE = re.compile(
    r"\b(?:NCLT|CIRP|corporate\s+insolvency\s+resolution\s+process|insolvency|moratorium|"
    r"reconstruction(?:\s+scheme)?|resolution\s+plan|liquidation|bankruptcy)\b",
    re.IGNORECASE,
)
_RATING_DOWNGRADE_RE = re.compile(
    r"\b(?:downgrade|downgraded|rating\s+cut|lowered\s+(?:the\s+)?rating|downward\s+revision)\b",
    re.IGNORECASE,
)
_CREDIT_WATCH_NEG_RE = re.compile(
    r"\b(?:credit\s+watch\s+(?:with\s+)?negative|rating\s+watch\s+(?:with\s+)?negative|"
    r"watch\s+negative|negative\s+outlook|rating\s+under\s+watch\s+(?:with\s+)?negative)\b",
    re.IGNORECASE,
)

_KMP_ROLE_RE = re.compile(
    r"\b(?:CFO|Chief\s+Financial\s+Officer|CEO|Chief\s+Executive\s+Officer|MD|Managing\s+Director|"
    r"Whole[\s-]+time\s+Director|Company\s+Secretary|Compliance\s+Officer|CS|"
    r"Chief\s+Risk\s+Officer|Chief\s+Vigilance\s+Officer|KMP|Key\s+Managerial\s+Personnel)\b",
    re.IGNORECASE,
)
_KMP_TURNOVER_VERB_RE = re.compile(
    r"\b(?:cessation|resignation|resigned|stepped\s+down|stepping\s+down|termination|removed|"
    r"change\s+in\s+company\s+secretary(?:/compliance\s+officer)?)\b",
    re.IGNORECASE,
)
_KMP_DISCLOSURE_TYPE_RE = re.compile(
    r"\b(?:resignation\s+of\s+director/kmp/smp|resignation\s+of\s+managing\s+director|"
    r"change\s+in\s+company\s+secretary(?:/compliance\s+officer)?)\b",
    re.IGNORECASE,
)
_ACTION_TAKEN_TYPE_RE = re.compile(
    r"\baction\s*\(s\)\s*(?:taken|initiated)\s+or\s+orders?\s+passed\b",
    re.IGNORECASE,
)
_REGULATOR_ACTION_RE = re.compile(
    r"(?:\b(?:SEBI|RBI|Reserve\s+Bank\s+of\s+India|NSE|BSE|SAT)\b.{0,80}"
    r"\b(?:order\s+passed|action\s+taken|penalty|imposed|show\s+cause|adjudication|enforcement|restraint)\b|"
    r"\b(?:order\s+passed|action\s+taken|penalty|show\s+cause|adjudication|enforcement)\b.{0,80}"
    r"\b(?:SEBI|RBI|Reserve\s+Bank\s+of\s+India|NSE|BSE|SAT)\b)",
    re.IGNORECASE,
)


@runtime_checkable
class IndiaFilingLike(Protocol):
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
    def retrieved_at(self) -> datetime: ...

    @property
    def raw_payload_reference(self) -> str: ...

    @property
    def payload_sha256(self) -> str: ...

    @property
    def document_metadata(self) -> dict[str, Any] | None: ...


class RuleEvaluation(BaseModel):
    model_config = ConfigDict(frozen=True)

    triggered: bool
    detection_status: DetectionStatus = "CLEARED"
    score: Decimal | None = None
    matched_signals: tuple[str, ...] = ()
    evidence_summary: str = ""
    evidence_details: dict[str, Any] = Field(default_factory=dict)
    reporting_period_end: date | None = None


class IndiaForensicDetectionReport(ForensicDetectorResult):
    rules_upserted: int = 0
    flags_persisted: int = 0
    entities_with_filings: int = 0
    entities_with_zero_filings: int = 0
    zero_filing_entities: list[str] = Field(default_factory=list)
    flags_by_rule: dict[str, int] = Field(default_factory=dict)


def get_india_forensic_rules() -> list[ForensicRuleSpec]:
    return [
        ForensicRuleSpec(
            rule_id=RULE_IN_AUDITOR_RESIGNATION_QUALIFIED,
            rule_version=INDIA_RULE_VERSION,
            market="IN",
            category="AUDITOR",
            severity="CRITICAL",
            description=(
                "Auditor resignation, modified/qualified/adverse/disclaimer audit opinion, "
                "or SEBI Reg 30 Change in Auditors disclosures."
            ),
            parameters={
                "signals": [
                    "AUDITOR_RESIGNATION",
                    "MODIFIED_OR_QUALIFIED_OPINION",
                    "CHANGE_IN_AUDITORS_DISCLOSURE",
                ]
            },
            valid_from=INDIA_RULE_VALID_FROM,
            valid_to=OPEN_ENDED_VALID_TO,
        ),
        ForensicRuleSpec(
            rule_id=RULE_IN_SEBI_REG33_LATE_RESULTS,
            rule_version=INDIA_RULE_VERSION,
            market="IN",
            category="LATE_FILING",
            severity="HIGH",
            description=(
                "SEBI LODR Regulation 33 delayed financial results (>45 days quarterly or "
                ">60 days annual when reporting_period_end is verifiable on announcement)."
            ),
            parameters={"quarterly_deadline_days": 45, "annual_deadline_days": 60},
            valid_from=INDIA_RULE_VALID_FROM,
            valid_to=OPEN_ENDED_VALID_TO,
        ),
        ForensicRuleSpec(
            rule_id=RULE_IN_PROMOTER_PLEDGE_SAST,
            rule_version=INDIA_RULE_VERSION,
            market="IN",
            category="INSIDER_PLEDGE",
            severity="HIGH",
            description=(
                "Promoter encumbrance/pledge invocation, creation, or release under SEBI SAST Reg 31 "
                "or SAST distress alerts from NSE/BSE disclosures."
            ),
            parameters={
                "signals": [
                    "PLEDGE_INVOCATION",
                    "REG31_ENCUMBRANCE",
                    "PROMOTER_PLEDGE_ENCUMBRANCE",
                    "SAST_DISTRESS_ALERT",
                ]
            },
            valid_from=INDIA_RULE_VALID_FROM,
            valid_to=OPEN_ENDED_VALID_TO,
        ),
        ForensicRuleSpec(
            rule_id=RULE_IN_CREDIT_RATING_DISTRESS,
            rule_version=INDIA_RULE_VERSION,
            market="IN",
            category="RATING_DISTRESS",
            severity="CRITICAL",
            description=(
                "Credit rating downgrade, default rating (D / CARE D / ICRA D), Credit Watch Negative, "
                "or NCLT/CIRP/Insolvency/Moratorium/Reconstruction/Resolution Plan disclosures."
            ),
            parameters={
                "signals": [
                    "RATING_DEFAULT",
                    "INSOLVENCY_NCLT_CIRP",
                    "RATING_DOWNGRADE",
                    "CREDIT_WATCH_NEGATIVE",
                ]
            },
            valid_from=INDIA_RULE_VALID_FROM,
            valid_to=OPEN_ENDED_VALID_TO,
        ),
        ForensicRuleSpec(
            rule_id=RULE_IN_GOVERNANCE_KMP_TURNOVER,
            rule_version=INDIA_RULE_VERSION,
            market="IN",
            category="GOVERNANCE",
            severity="MEDIUM",
            description=(
                "CFO/CEO/MD/CS cessation or resignation, or Action(s) taken or orders passed "
                "(SEBI/RBI/exchange enforcement actions)."
            ),
            parameters={
                "signals": [
                    "KMP_CESSATION_RESIGNATION",
                    "REGULATORY_ENFORCEMENT_ACTION",
                ]
            },
            valid_from=INDIA_RULE_VALID_FROM,
            valid_to=OPEN_ENDED_VALID_TO,
        ),
    ]


def _quantize_score(value: Decimal) -> Decimal:
    clamped = min(Decimal("1.000000"), max(Decimal("0.000000"), value))
    return clamped.quantize(_SCORE_QUANT, rounding=ROUND_HALF_UP)


def _extract_text_parts(
    filing_type: str,
    headline: str | None,
    document_metadata: Mapping[str, Any] | None = None,
) -> tuple[str, str, str, str]:
    meta = document_metadata or {}
    ft = " ".join(str(filing_type or "").split())
    subcat = " ".join(str(meta.get("subcatname") or "").split())
    hd = " ".join(str(headline or "").split())
    extra = " ".join(
        str(meta.get(k) or "")
        for k in ("summary", "description", "remarks", "category_description")
        if meta.get(k)
    )
    combined = " | ".join(part for part in (ft, subcat, hd, " ".join(extra.split())) if part)
    return ft, subcat, hd, combined


def _parse_date_fragment(fragment: str) -> date | None:
    cleaned = " ".join(fragment.strip().split())
    if not cleaned:
        return None
    m_iso = _DATE_ISO_RE.match(cleaned)
    if m_iso:
        try:
            return date(int(m_iso.group(1)), int(m_iso.group(2)), int(m_iso.group(3)))
        except ValueError:
            return None
    m_dmy_txt = _DATE_DMY_MONTH_RE.match(cleaned)
    if m_dmy_txt:
        month = _MONTH_MAP.get(m_dmy_txt.group(2).lower())
        if month is not None:
            try:
                return date(int(m_dmy_txt.group(3)), month, int(m_dmy_txt.group(1)))
            except ValueError:
                return None
    m_mdy_txt = _DATE_MONTH_DY_RE.match(cleaned)
    if m_mdy_txt:
        month = _MONTH_MAP.get(m_mdy_txt.group(1).lower())
        if month is not None:
            try:
                return date(int(m_mdy_txt.group(3)), month, int(m_mdy_txt.group(2)))
            except ValueError:
                return None
    m_num = _DATE_NUMERIC_DMY_RE.match(cleaned)
    if m_num:
        try:
            return date(int(m_num.group(3)), int(m_num.group(2)), int(m_num.group(1)))
        except ValueError:
            return None
    return None


def extract_verifiable_reporting_period_end(
    filing_type: str,
    headline: str | None,
    document_metadata: Mapping[str, Any] | None = None,
) -> tuple[date | None, bool]:
    _, _, hd, combined = _extract_text_parts(filing_type, headline, document_metadata)
    is_annual = bool(_ANNUAL_PERIOD_RE.search(combined))

    meta = document_metadata or {}
    meta_period = meta.get("reporting_period_end")
    if isinstance(meta_period, date) and not isinstance(meta_period, datetime):
        if meta_period.month == 3 and meta_period.day == 31 and not re.search(
            r"\bhalf[\s-]+year\b|\bnine[\s-]+months\b", combined, re.IGNORECASE
        ):
            is_annual = True
        return meta_period, is_annual
    if isinstance(meta_period, str):
        parsed_meta = _parse_date_fragment(meta_period)
        if parsed_meta is not None:
            if parsed_meta.month == 3 and parsed_meta.day == 31 and not re.search(
                r"\bhalf[\s-]+year\b|\bnine[\s-]+months\b", combined, re.IGNORECASE
            ):
                is_annual = True
            return parsed_meta, is_annual

    for candidate_text in (hd, combined):
        m = _ENDED_ANCHOR_RE.search(candidate_text)
        if m:
            parsed = _parse_date_fragment(m.group(1))
            if parsed is not None:
                if parsed.month == 3 and parsed.day == 31 and not re.search(
                    r"\bhalf[\s-]+year\b|\bnine[\s-]+months\b", candidate_text, re.IGNORECASE
                ):
                    is_annual = True
                return parsed, is_annual
    return None, is_annual


def evaluate_auditor_resignation_qualified(
    filing_type: str,
    headline: str | None,
    document_metadata: Mapping[str, Any] | None = None,
) -> RuleEvaluation:
    ft, subcat, hd, combined = _extract_text_parts(filing_type, headline, document_metadata)
    signals: list[str] = []
    weights: list[Decimal] = []

    if _AUDITOR_RESIGNATION_RE.search(combined):
        signals.append("AUDITOR_RESIGNATION")
        weights.append(Decimal("0.95"))
    if _AUDITOR_OPINION_RE.search(combined):
        signals.append("MODIFIED_OR_QUALIFIED_OPINION")
        weights.append(Decimal("0.90"))
    if _CHANGE_IN_AUDITOR_RE.search(ft) or _CHANGE_IN_AUDITOR_RE.search(subcat) or _CHANGE_IN_AUDITOR_RE.search(hd):
        signals.append("CHANGE_IN_AUDITORS_DISCLOSURE")
        weights.append(Decimal("0.75"))

    if not signals:
        return RuleEvaluation(triggered=False, detection_status="CLEARED")

    score = _quantize_score(max(weights) + Decimal("0.05") * Decimal(len(signals) - 1))
    return RuleEvaluation(
        triggered=True,
        detection_status="TRIGGERED",
        score=score,
        matched_signals=tuple(signals),
        evidence_summary=f"Auditor forensic disclosure ({', '.join(signals)}): {(hd or ft)[:220]}",
        evidence_details={"matched_text": (hd or ft)[:400]},
    )


def evaluate_sebi_reg33_late_results(
    filing_type: str,
    headline: str | None,
    published_at_utc: datetime,
    reporting_period_end: date | None = None,
    document_metadata: Mapping[str, Any] | None = None,
    quarterly_deadline_days: int = 45,
    annual_deadline_days: int = 60,
) -> RuleEvaluation:
    pub_utc = ensure_utc(published_at_utc)
    pub_ist_date = pub_utc.astimezone(IST).date()
    ft, subcat, hd, combined = _extract_text_parts(filing_type, headline, document_metadata)

    if _REG33_EXPLICIT_DELAY_RE.search(combined):
        parsed_period, is_annual = extract_verifiable_reporting_period_end(filing_type, headline, document_metadata)
        period_end = reporting_period_end or parsed_period
        return RuleEvaluation(
            triggered=True,
            detection_status="TRIGGERED",
            score=Decimal("0.850000"),
            matched_signals=("REG33_EXPLICIT_DELAY_DISCLOSURE",),
            evidence_summary=f"SEBI LODR Reg 33 delayed financial results disclosure: {(hd or ft)[:220]}",
            evidence_details={
                "published_ist_date": pub_ist_date.isoformat(),
                "reporting_period_end": period_end.isoformat() if period_end else None,
                "period_type": "ANNUAL" if is_annual else "QUARTERLY",
            },
            reporting_period_end=period_end,
        )

    is_results_filing = bool(
        _RESULTS_INCLUDE_RE.search(ft)
        or _RESULTS_INCLUDE_RE.search(subcat)
        or (_RESULTS_INCLUDE_RE.search(hd) and not _RESULTS_EXCLUDE_RE.search(combined))
    )
    if not is_results_filing or _RESULTS_EXCLUDE_RE.search(combined):
        return RuleEvaluation(triggered=False, detection_status="CLEARED")

    parsed_period, parsed_annual = extract_verifiable_reporting_period_end(filing_type, headline, document_metadata)
    period_end = reporting_period_end or parsed_period
    if period_end is None:
        return RuleEvaluation(triggered=False, detection_status="CLEARED")

    is_annual = parsed_annual or (
        period_end.month == 3
        and period_end.day == 31
        and not re.search(r"\bhalf[\s-]+year\b|\bnine[\s-]+months\b", combined, re.IGNORECASE)
    )
    deadline_days = annual_deadline_days if is_annual else quarterly_deadline_days
    days_elapsed = (pub_ist_date - period_end).days
    if days_elapsed <= deadline_days:
        return RuleEvaluation(
            triggered=False,
            detection_status="CLEARED",
            reporting_period_end=period_end,
        )
    if reporting_period_end is None and days_elapsed > 540:
        return RuleEvaluation(triggered=False, detection_status="CLEARED")

    days_overdue = days_elapsed - deadline_days
    signal = "REG33_ANNUAL_LATE" if is_annual else "REG33_QUARTERLY_LATE"
    score = _quantize_score(Decimal("0.650000") + Decimal(days_overdue) / Decimal("100"))
    return RuleEvaluation(
        triggered=True,
        detection_status="TRIGGERED",
        score=score,
        matched_signals=(signal,),
        evidence_summary=(
            f"SEBI Reg 33 late {'annual' if is_annual else 'quarterly'} results: "
            f"filed {days_elapsed}d after {period_end.isoformat()} (limit {deadline_days}d, "
            f"+{days_overdue}d overdue)"
        ),
        evidence_details={
            "reporting_period_end": period_end.isoformat(),
            "published_ist_date": pub_ist_date.isoformat(),
            "days_after_period_end": days_elapsed,
            "deadline_days": deadline_days,
            "days_overdue": days_overdue,
            "period_type": "ANNUAL" if is_annual else "QUARTERLY",
        },
        reporting_period_end=period_end,
    )


def evaluate_promoter_pledge_sast(
    filing_type: str,
    headline: str | None,
    document_metadata: Mapping[str, Any] | None = None,
) -> RuleEvaluation:
    ft, _, hd, combined = _extract_text_parts(filing_type, headline, document_metadata)
    if _TRADING_WINDOW_RE.search(combined) and not _PLEDGE_ENCUMBRANCE_RE.search(combined):
        return RuleEvaluation(triggered=False, detection_status="CLEARED")

    signals: list[str] = []
    weights: list[Decimal] = []

    if _PLEDGE_INVOCATION_RE.search(combined):
        signals.append("PLEDGE_INVOCATION")
        weights.append(Decimal("0.95"))
    if _REG31_PLEDGE_RE.search(combined):
        signals.append("REG31_ENCUMBRANCE")
        weights.append(Decimal("0.80"))
    if _PLEDGE_ENCUMBRANCE_RE.search(combined):
        signals.append("PROMOTER_PLEDGE_ENCUMBRANCE")
        weights.append(Decimal("0.75"))
    if _SAST_CONTEXT_RE.search(combined) and _SAST_DISTRESS_RE.search(combined):
        signals.append("SAST_DISTRESS_ALERT")
        weights.append(Decimal("0.85"))

    if not signals:
        return RuleEvaluation(triggered=False, detection_status="CLEARED")

    score = _quantize_score(max(weights) + Decimal("0.04") * Decimal(len(signals) - 1))
    return RuleEvaluation(
        triggered=True,
        detection_status="TRIGGERED",
        score=score,
        matched_signals=tuple(signals),
        evidence_summary=f"Promoter pledge/SAST disclosure ({', '.join(signals)}): {(hd or ft)[:220]}",
        evidence_details={"matched_text": (hd or ft)[:400]},
    )


def evaluate_credit_rating_distress(
    filing_type: str,
    headline: str | None,
    document_metadata: Mapping[str, Any] | None = None,
) -> RuleEvaluation:
    ft, _, hd, combined = _extract_text_parts(filing_type, headline, document_metadata)
    signals: list[str] = []
    weights: list[Decimal] = []

    if _RATING_DEFAULT_RE.search(combined):
        signals.append("RATING_DEFAULT")
        weights.append(Decimal("1.00"))
    if _INSOLVENCY_NCLT_RE.search(combined):
        signals.append("INSOLVENCY_NCLT_CIRP")
        weights.append(Decimal("0.95"))
    if _RATING_DOWNGRADE_RE.search(combined):
        signals.append("RATING_DOWNGRADE")
        weights.append(Decimal("0.85"))
    if _CREDIT_WATCH_NEG_RE.search(combined):
        signals.append("CREDIT_WATCH_NEGATIVE")
        weights.append(Decimal("0.75"))

    if not signals:
        return RuleEvaluation(triggered=False, detection_status="CLEARED")

    score = _quantize_score(max(weights) + Decimal("0.03") * Decimal(len(signals) - 1))
    return RuleEvaluation(
        triggered=True,
        detection_status="TRIGGERED",
        score=score,
        matched_signals=tuple(signals),
        evidence_summary=f"Credit rating / insolvency distress ({', '.join(signals)}): {(hd or ft)[:220]}",
        evidence_details={"matched_text": (hd or ft)[:400]},
    )


def evaluate_governance_kmp_turnover(
    filing_type: str,
    headline: str | None,
    document_metadata: Mapping[str, Any] | None = None,
) -> RuleEvaluation:
    ft, subcat, hd, combined = _extract_text_parts(filing_type, headline, document_metadata)
    signals: list[str] = []
    weights: list[Decimal] = []

    has_kmp_role = bool(_KMP_ROLE_RE.search(combined))
    has_turnover = bool(_KMP_TURNOVER_VERB_RE.search(combined))
    has_kmp_type = bool(_KMP_DISCLOSURE_TYPE_RE.search(ft) or _KMP_DISCLOSURE_TYPE_RE.search(subcat))

    if (has_kmp_role and has_turnover) or has_kmp_type:
        signals.append("KMP_CESSATION_RESIGNATION")
        weights.append(Decimal("0.80") if has_kmp_role else Decimal("0.70"))

    has_action_type = bool(_ACTION_TAKEN_TYPE_RE.search(ft) or _ACTION_TAKEN_TYPE_RE.search(subcat))
    has_regulator_action = bool(_REGULATOR_ACTION_RE.search(combined))
    if has_action_type or has_regulator_action:
        signals.append("REGULATORY_ENFORCEMENT_ACTION")
        weights.append(Decimal("0.85") if has_regulator_action else Decimal("0.70"))

    if not signals:
        return RuleEvaluation(triggered=False, detection_status="CLEARED")

    score = _quantize_score(max(weights) + Decimal("0.05") * Decimal(len(signals) - 1))
    return RuleEvaluation(
        triggered=True,
        detection_status="TRIGGERED",
        score=score,
        matched_signals=tuple(signals),
        evidence_summary=f"Governance/KMP/enforcement disclosure ({', '.join(signals)}): {(hd or ft)[:220]}",
        evidence_details={"matched_text": (hd or ft)[:400]},
    )


def _evaluate_rule_for_filing(
    rule: ForensicRuleSpec,
    filing: IndiaFilingLike,
) -> RuleEvaluation:
    if rule.rule_id == RULE_IN_AUDITOR_RESIGNATION_QUALIFIED:
        return evaluate_auditor_resignation_qualified(
            filing.filing_type, filing.headline, filing.document_metadata
        )
    if rule.rule_id == RULE_IN_SEBI_REG33_LATE_RESULTS:
        q_days = int(rule.parameters.get("quarterly_deadline_days", 45))
        a_days = int(rule.parameters.get("annual_deadline_days", 60))
        return evaluate_sebi_reg33_late_results(
            filing.filing_type,
            filing.headline,
            filing.published_at_utc,
            reporting_period_end=filing.reporting_period_end,
            document_metadata=filing.document_metadata,
            quarterly_deadline_days=q_days,
            annual_deadline_days=a_days,
        )
    if rule.rule_id == RULE_IN_PROMOTER_PLEDGE_SAST:
        return evaluate_promoter_pledge_sast(
            filing.filing_type, filing.headline, filing.document_metadata
        )
    if rule.rule_id == RULE_IN_CREDIT_RATING_DISTRESS:
        return evaluate_credit_rating_distress(
            filing.filing_type, filing.headline, filing.document_metadata
        )
    if rule.rule_id == RULE_IN_GOVERNANCE_KMP_TURNOVER:
        return evaluate_governance_kmp_turnover(
            filing.filing_type, filing.headline, filing.document_metadata
        )
    return RuleEvaluation(triggered=False, detection_status="CLEARED")


class IndiaForensicWorker:
    worker_name: str = "india_forensic_worker"
    market: Literal["US", "IN"] = "IN"

    def __init__(
        self,
        session: Session | None = None,
        filings_by_entity: Mapping[UUID, Sequence[IndiaFilingLike]] | None = None,
    ) -> None:
        self.session = session
        self._filings_by_entity = filings_by_entity

    def _load_filings(self, entity_id: UUID, as_of_utc: datetime) -> list[IndiaFilingLike]:
        if self._filings_by_entity is not None:
            raw = self._filings_by_entity.get(entity_id, ())
            filtered = [
                f
                for f in raw
                if f.market == "IN" and ensure_utc(f.published_at_utc) <= as_of_utc
            ]
            return sorted(filtered, key=lambda f: (ensure_utc(f.published_at_utc), f.source_record_id))
        if self.session is not None:
            rows = (
                self.session.execute(
                    select(Filing)
                    .where(
                        and_(
                            Filing.entity_id == entity_id,
                            Filing.market == "IN",
                            Filing.published_at_utc <= as_of_utc,
                        )
                    )
                    .order_by(Filing.published_at_utc.asc(), Filing.source_record_id.asc())
                )
                .scalars()
                .all()
            )
            return list(rows)
        return []

    def _resolve_exec_open_utc(
        self,
        exchange: str,
        pub_utc: datetime,
        existing_exec_open: datetime,
    ) -> datetime:
        exec_open = ensure_utc(existing_exec_open)
        if exec_open >= pub_utc:
            return exec_open
        mapped = map_to_next_exec_session(exchange=exchange, published_at_utc=pub_utc, db_session=self.session)
        return ensure_utc(mapped.next_exec_session_open_utc)

    def evaluate_entity_filings(
        self,
        target: EntityTarget,
        filings: Sequence[IndiaFilingLike],
        rules: Sequence[ForensicRuleSpec],
        as_of_utc: datetime,
    ) -> ForensicDetectorResult:
        as_of = ensure_utc(as_of_utc)
        if target.market != "IN":
            return ForensicDetectorResult(
                worker_name=self.worker_name,
                market="IN",
                entities_evaluated=0,
                issues=[f"SKIPPED_NON_IN_ENTITY: {target.ticker} has market={target.market}"],
            )

        active_rules = [
            r for r in rules if r.market in ("IN", "ALL") and is_valid_at(r.valid_from, r.valid_to, as_of)
        ]
        eligible_filings = sorted(
            (f for f in filings if f.market == "IN" and ensure_utc(f.published_at_utc) <= as_of),
            key=lambda f: (ensure_utc(f.published_at_utc), f.source_record_id),
        )

        if not eligible_filings:
            return ForensicDetectorResult(
                worker_name=self.worker_name,
                market="IN",
                entities_evaluated=1,
                flags_triggered=0,
                flags_indeterminate=0,
                candidates=[],
                issues=[
                    f"NO_FILINGS_AVAILABLE: {target.ticker} ({target.entity_id}) has 0 India filings "
                    f"as of {as_of.isoformat()}; zero forensic flags emitted."
                ],
            )

        candidates: list[ForensicFlagCandidate] = []
        issues: list[str] = []
        indeterminate_count = 0

        for filing in eligible_filings:
            src_tz = filing.source_timezone or "Asia/Kolkata"
            pub_utc = normalize_to_utc(filing.published_at_utc, src_tz)
            src_pub_utc = normalize_to_utc(filing.source_published_at, src_tz)
            exec_open_utc = self._resolve_exec_open_utc(
                filing.exchange,
                pub_utc,
                filing.next_exec_session_open_utc,
            )
            pub_ist_iso = pub_utc.astimezone(IST).isoformat()
            ret_utc = ensure_utc(filing.retrieved_at)

            for rule in active_rules:
                evaluation = _evaluate_rule_for_filing(rule, filing)
                if evaluation.detection_status == "INDETERMINATE_MISSING_DATA":
                    indeterminate_count += 1
                if not evaluation.triggered:
                    continue

                candidates.append(
                    ForensicFlagCandidate(
                        entity_id=filing.entity_id,
                        filing_id=filing.filing_id,
                        market="IN",
                        exchange=filing.exchange,
                        rule_id=rule.rule_id,
                        rule_version=rule.rule_version,
                        category=rule.category,
                        severity=rule.severity,
                        score=evaluation.score,
                        source_published_at=src_pub_utc,
                        source_timezone="Asia/Kolkata",
                        published_at_utc=pub_utc,
                        next_exec_session_open_utc=exec_open_utc,
                        reporting_period_end=evaluation.reporting_period_end or filing.reporting_period_end,
                        source_provider=filing.source_provider,
                        source_record_id=filing.source_record_id[:192],
                        evidence_summary=evaluation.evidence_summary,
                        evidence_json={
                            **evaluation.evidence_details,
                            "matched_signals": list(evaluation.matched_signals),
                            "filing_type": filing.filing_type,
                            "source_published_at_ist": pub_ist_iso,
                            "source_timezone_original": src_tz,
                        },
                        raw_payload_reference=filing.raw_payload_reference,
                        payload_sha256=filing.payload_sha256,
                        retrieved_at_utc=ret_utc,
                        detection_status=evaluation.detection_status,
                    )
                )

        return ForensicDetectorResult(
            worker_name=self.worker_name,
            market="IN",
            entities_evaluated=1,
            flags_triggered=len(candidates),
            flags_indeterminate=indeterminate_count,
            candidates=candidates,
            issues=issues,
        )

    def detect_for_entity(
        self,
        target: EntityTarget,
        rules: list[ForensicRuleSpec],
        as_of_utc: datetime,
    ) -> ForensicDetectorResult:
        as_of = ensure_utc(as_of_utc)
        if self.session is None and self._filings_by_entity is None:
            return ForensicDetectorResult(
                worker_name=self.worker_name,
                market="IN",
                entities_evaluated=1,
                issues=[
                    f"NO_FILINGS_SOURCE: {target.ticker} ({target.entity_id}) evaluated without "
                    "DB session or filings store; zero forensic flags emitted."
                ],
            )
        filings = self._load_filings(target.entity_id, as_of)
        return self.evaluate_entity_filings(target, filings, rules, as_of)


def _resolve_entity_ticker(session: Session, entity: Entity) -> tuple[str, str]:
    ident = (
        session.execute(
            select(SecurityIdentifier)
            .where(SecurityIdentifier.entity_id == entity.entity_id)
            .order_by(SecurityIdentifier.valid_to.is_(None).desc(), SecurityIdentifier.valid_from.desc())
        )
        .scalars()
        .first()
    )
    if ident is not None and ident.ticker:
        return ident.ticker, ident.exchange
    return entity.legal_name, "XNSE"


def run_india_forensic_detection(
    session: Session,
    as_of_utc: datetime | None = None,
) -> IndiaForensicDetectionReport:
    as_of = ensure_utc(as_of_utc) if as_of_utc is not None else datetime.now(UTC)
    rules = get_india_forensic_rules()
    rules_upserted = upsert_forensic_rule_versions(session, rules)

    entities = (
        session.execute(
            select(Entity)
            .where(
                and_(
                    Entity.primary_country == "IN",
                    Entity.entity_type == "EQUITY",
                )
            )
            .order_by(Entity.legal_name.asc(), Entity.entity_id.asc())
        )
        .scalars()
        .all()
    )

    worker = IndiaForensicWorker(session=session)
    all_candidates: list[ForensicFlagCandidate] = []
    all_issues: list[str] = []
    zero_filing_entities: list[str] = []
    entities_with_filings = 0
    indeterminate_total = 0
    flags_by_rule: dict[str, int] = {r.rule_id: 0 for r in rules}

    for entity in entities:
        ticker, exchange = _resolve_entity_ticker(session, entity)
        target = EntityTarget(
            entity_id=entity.entity_id,
            market="IN",
            exchange=exchange,
            ticker=ticker,
            isin=entity.isin,
            currency="INR",
            entity_type=entity.entity_type,
            status=entity.status,
        )
        result = worker.detect_for_entity(target, rules, as_of)
        indeterminate_total += result.flags_indeterminate
        all_issues.extend(result.issues)
        if result.issues and any(issue.startswith("NO_FILINGS_AVAILABLE:") for issue in result.issues):
            zero_filing_entities.append(ticker)
        else:
            entities_with_filings += 1
        for candidate in result.candidates:
            all_candidates.append(candidate)
            flags_by_rule[candidate.rule_id] = flags_by_rule.get(candidate.rule_id, 0) + 1

    flags_persisted = upsert_forensic_flags(session, all_candidates) if all_candidates else 0

    return IndiaForensicDetectionReport(
        worker_name=worker.worker_name,
        market="IN",
        entities_evaluated=len(entities),
        flags_triggered=len(all_candidates),
        flags_indeterminate=indeterminate_total,
        candidates=all_candidates,
        issues=all_issues,
        rules_upserted=rules_upserted,
        flags_persisted=flags_persisted,
        entities_with_filings=entities_with_filings,
        entities_with_zero_filings=len(zero_filing_entities),
        zero_filing_entities=zero_filing_entities,
        flags_by_rule=flags_by_rule,
    )
