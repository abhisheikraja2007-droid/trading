import hashlib
import html
import json
import math
import re
import xml.etree.ElementTree as ET
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Literal
from uuid import UUID
from zoneinfo import ZoneInfo

import httpx
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import and_, select
from sqlalchemy.orm import Session

from forensics.evidence import (
    EvidenceRef,
    build_provenance_evidence,
    format_evidence_summary,
    register_or_reference_payload,
)
from forensics.models import (
    RuleConfigRecord,
    Step1DetectorReport,
    Step1FlagStatus,
    Step1ForensicFlag,
    Step1SeverityLevel,
)
from forensics.rule_engine import get_default_registry
from pit_research.calendars.execution_mapper import map_to_next_exec_session_open_utc
from pit_research.calendars.registry import ExchangeCalendarService, normalize_exchange
from pit_research.config import get_settings
from pit_research.db.models import Entity, Filing, SecurityIdentifier, UniverseMembership
from pit_research.db.temporal import ensure_utc, is_valid_at
from pit_research.ingestion.base import RawPayloadStore
from pit_research.ingestion.contracts import EntityTarget, FilingRecord
from pit_research.ingestion.retry import (
    ConfigurableRateLimiter,
    RetryableHttpError,
    RetryConfig,
    request_with_retry,
)
from pit_research.ingestion.sec_edgar import (
    SEC_ARCHIVE_BASE_URL,
    SEC_MAX_RATE_LIMIT_RPS,
    SecEdgarWorker,
    _normalize_cik10,
)
from pit_research.universe.definitions import SANDBOX_48_UNIVERSE_NAME

FLAG_US_AUDITOR_RESIGNATION = "US_AUDITOR_RESIGNATION"
FLAG_US_ACCOUNTING_RESTATEMENT = "US_ACCOUNTING_RESTATEMENT"
FLAG_US_FORM4_CLUSTER_SELL = "US_FORM4_CLUSTER_SELL"
FLAG_US_SBC_DILUTION = "US_SBC_DILUTION"

SEC_COMPANYFACTS_URL = "https://data.sec.gov/api/xbrl/companyfacts/CIK{cik10}.json"
US_EASTERN_TZ = ZoneInfo("America/New_York")
DEFAULT_XBRL_FILED_WALL_TIME = time(17, 30, 0)
DEFAULT_US_HISTORY_START = date(2018, 1, 1)

STEP1_US_FORMS: frozenset[str] = frozenset(
    {
        "8-K",
        "8-K/A",
        "10-K",
        "10-K/A",
        "10-Q",
        "10-Q/A",
        "4",
        "4/A",
    }
)

SBC_CONCEPTS: tuple[str, ...] = (
    "ShareBasedCompensation",
    "AllocatedShareBasedCompensationExpense",
)
OCF_CONCEPTS: tuple[str, ...] = (
    "NetCashProvidedByUsedInOperatingActivities",
    "NetCashProvidedByUsedInOperatingActivitiesContinuingOperations",
)
DILUTED_SHARES_CONCEPTS: tuple[str, ...] = ("WeightedAverageNumberOfDilutedSharesOutstanding",)

_DEC6 = Decimal("0.000001")
_SCORE_Q = Decimal("0.000001")
_KNOWN_AUDIT_FIRMS: tuple[str, ...] = (
    "PricewaterhouseCoopers LLP",
    "PricewaterhouseCoopers",
    "Ernst & Young LLP",
    "Ernst & Young",
    "Deloitte & Touche LLP",
    "Deloitte & Touche",
    "KPMG LLP",
    "KPMG",
    "BDO USA, P.C.",
    "BDO USA, LLP",
    "BDO USA",
    "Grant Thornton LLP",
    "Grant Thornton",
    "RSM US LLP",
    "Crowe LLP",
    "Marcum LLP",
    "Forvis Mazars, LLP",
    "Mazars USA LLP",
    "WithumSmith+Brown, PC",
    "Moss Adams LLP",
    "Baker Tilly US, LLP",
    "CohnReznick LLP",
    "EisnerAmper LLP",
    "CBIZ CPAs P.C.",
    "PKF O'Connor Davies, LLP",
    "UHY LLP",
)


class UsFilingRecord(BaseModel):
    model_config = ConfigDict(frozen=True)

    entity_id: UUID
    filing_id: UUID | None = None
    cik: str
    exchange: str
    ticker: str | None = None
    filing_type: str
    accession_number: str
    headline: str | None = None
    reporting_period_end: date | None = None
    source_published_at: datetime
    source_timezone: str = "America/New_York"
    filed_at_utc: datetime
    next_exec_session_open_utc: datetime
    source_provider: str = "sec_edgar"
    source_record_id: str
    source_url: str | None = None
    raw_payload_reference: str
    payload_sha256: str
    retrieved_at_utc: datetime
    document_metadata: dict[str, Any] = Field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class UsEntityContext:
    entity_id: UUID
    cik: str
    exchange: str
    ticker: str
    legal_name: str


@dataclass(frozen=True, slots=True)
class Form4Transaction:
    entity_id: UUID
    filing_id: UUID | None
    issuer_cik: str
    accession_number: str
    document_type: str
    filed_at_utc: datetime
    source_published_at: datetime
    next_exec_session_open_utc: datetime
    date_of_original_submission: date | None
    insider_key: str
    insider_cik: str | None
    insider_name: str
    roles: tuple[str, ...]
    officer_title: str | None
    has_verified_role: bool
    transaction_date: date
    transaction_code: str
    shares: Decimal
    price_per_share: Decimal | None
    acquired_disposed: str
    is_10b5_1: bool
    is_non_derivative: bool
    source_url: str
    raw_payload_reference: str
    payload_sha256: str


@dataclass(frozen=True, slots=True)
class Form4ParseOutcome:
    transactions: tuple[Form4Transaction, ...]
    issuer_cik: str | None
    cik_matches_entity: bool
    excluded_counts: dict[str, int]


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


def _quantize6(value: float | Decimal) -> Decimal:
    dec = value if isinstance(value, Decimal) else Decimal(str(value))
    return dec.quantize(_DEC6, rounding=ROUND_HALF_UP)


def _clamp_score(value: float | Decimal) -> Decimal:
    dec = value if isinstance(value, Decimal) else Decimal(str(value))
    if dec < Decimal("0"):
        dec = Decimal("0")
    elif dec > Decimal("100"):
        dec = Decimal("100")
    return dec.quantize(_SCORE_Q, rounding=ROUND_HALF_UP)


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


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


def _parse_decimal(raw_val: Any) -> Decimal | None:
    if raw_val is None or isinstance(raw_val, bool):
        return None
    text = str(raw_val).strip().replace(",", "")
    if not text:
        return None
    try:
        val = Decimal(text)
    except InvalidOperation:
        return None
    if not val.is_finite():
        return None
    return val


def _is_truthy_xml_flag(raw_val: str | None) -> bool:
    if raw_val is None:
        return False
    return raw_val.strip().lower() in ("1", "true", "yes", "y")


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
        local_tz = ZoneInfo("Asia/Kolkata" if exchange in ("XNSE", "XBOM") else "America/New_York")
        open_hour, open_minute = (9, 15) if exchange in ("XNSE", "XBOM") else (9, 30)
        local_dt = pub_utc.astimezone(local_tz)
        candidate_date = local_dt.date()
        while True:
            if candidate_date.weekday() < 5:
                session_open_local = datetime(
                    candidate_date.year,
                    candidate_date.month,
                    candidate_date.day,
                    open_hour,
                    open_minute,
                    tzinfo=local_tz,
                )
                session_open_utc = session_open_local.astimezone(UTC)
                if session_open_utc >= pub_utc:
                    return session_open_utc
            candidate_date += timedelta(days=1)


def _resolve_rule(
    rule_id: str,
    *,
    as_of_utc: datetime,
    rules: Sequence[RuleConfigRecord] | Mapping[str, RuleConfigRecord] | None = None,
    rule: RuleConfigRecord | None = None,
) -> RuleConfigRecord:
    if rule is not None:
        return rule
    if isinstance(rules, Mapping) and rule_id in rules:
        return rules[rule_id]
    if isinstance(rules, Sequence):
        for item in rules:
            if item.rule_id == rule_id and is_valid_at(item.valid_from, item.valid_to, as_of_utc):
                return item
        for item in rules:
            if item.rule_id == rule_id:
                return item
    return get_default_registry().get_rule(rule_id, as_of_utc=as_of_utc)


def _extract_sec_items(document_metadata: Mapping[str, Any] | None) -> set[str]:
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


def strip_sec_xsl_from_url(url_or_doc: str) -> str:
    cleaned = url_or_doc.strip()
    if not cleaned:
        return cleaned
    return re.sub(r"/xsl[^/]+/", "/", cleaned)


def build_sec_document_url(cik: str, accession_number: str, primary_document: str | None) -> str:
    cik10 = _normalize_cik10(cik)
    cik_num = str(int(cik10))
    acc_clean = accession_number.replace("-", "").strip()
    base = SEC_ARCHIVE_BASE_URL.format(cik_num=cik_num, acc_clean=acc_clean)
    if primary_document:
        doc = primary_document.strip().lstrip("/")
        if doc:
            return f"{base}/{doc}"
    return f"{base}/index.json"


def build_raw_form4_xml_url(filing: UsFilingRecord) -> str | None:
    if filing.source_url:
        stripped = strip_sec_xsl_from_url(filing.source_url)
        if stripped.lower().endswith(".xml"):
            return stripped
    primary_doc = str(filing.document_metadata.get("primary_document") or "").strip()
    if primary_doc:
        doc_no_xsl = re.sub(r"^xsl[^/]+/", "", primary_doc.lstrip("/"))
        if doc_no_xsl.lower().endswith(".xml"):
            return build_sec_document_url(filing.cik, filing.accession_number, doc_no_xsl)
    return None


def clean_sec_html_text(raw_html: str) -> str:
    txt = re.sub(r"<ix:header>.*?</ix:header>", " ", raw_html, flags=re.S | re.I)
    txt = re.sub(r"<style[^>]*>.*?</style>", " ", txt, flags=re.S | re.I)
    txt = re.sub(r"<script[^>]*>.*?</script>", " ", txt, flags=re.S | re.I)
    txt = re.sub(r"<[^>]+>", " ", txt)
    txt = html.unescape(txt)
    txt = txt.replace("\xa0", " ")
    return re.sub(r"\s+", " ", txt).strip()


def _extract_item_section(cleaned_text: str, item_code: str) -> str:
    pattern = re.compile(rf"\bitem\s+{re.escape(item_code)}\b", re.I)
    match = pattern.search(cleaned_text)
    if not match:
        return cleaned_text[:12000]
    tail = cleaned_text[match.start() :]
    end_match = re.search(
        rf"\b(?:item\s+(?!{re.escape(item_code)}\b)\d+\.\d+|signatures?\b)",
        tail[12:],
        re.I,
    )
    if end_match:
        return tail[: 12 + end_match.start()][:12000]
    return tail[:12000]


def _extract_explanatory_section(cleaned_text: str) -> str:
    match = re.search(r"\bexplanatory\s+note\b", cleaned_text, re.I)
    if match:
        tail = cleaned_text[match.start() : match.start() + 8000]
        stop = re.search(r"\b(?:table\s+of\s+contents|part\s+i\b|item\s+1\.\s*business)\b", tail[40:], re.I)
        if stop:
            return tail[: 40 + stop.start()]
        return tail
    return cleaned_text[:8000]


def _strip_negated_phrases(text: str, patterns: Sequence[str]) -> str:
    masked = text
    for pat in patterns:
        masked = re.sub(pat, " ", masked, flags=re.I)
    return masked


def _extract_auditor_names(section_text: str) -> tuple[str | None, str | None, str | None]:
    former_auditor: str | None = None
    new_auditor: str | None = None

    found_ordered: list[tuple[int, str]] = []
    for firm in _KNOWN_AUDIT_FIRMS:
        m = re.search(re.escape(firm), section_text, re.I)
        if m:
            already = any(abs(pos - m.start()) < 6 for pos, _ in found_ordered)
            if not already:
                found_ordered.append((m.start(), m.group(0)))

    firm_regex = re.compile(
        r"\b([A-Z][A-Za-z0-9&.,' -]{2,55}?\s+(?:LLP|L\.L\.P\.|P\.C\.|PLLC|CPAs))\b"
    )
    for m in firm_regex.finditer(section_text):
        candidate = re.sub(r"\s+", " ", m.group(1)).strip(" ,.;:")
        if any(bad in candidate.lower() for bad in ("company", "committee", "securities", "exchange", "commission")):
            continue
        if not any(abs(pos - m.start()) < 10 for pos, _ in found_ordered):
            found_ordered.append((m.start(), candidate))

    found_ordered.sort(key=lambda item: item[0])

    new_cues = ("engaged", "appointed", "selected", "retained", "new independent")
    former_cues = ("dismissed", "resigned", "declined", "terminated", "former", "replaced", "audit reports")

    for pos, name in found_ordered:
        win_start = max(0, pos - 70)
        win_end = min(len(section_text), pos + len(name) + 40)
        local = section_text[win_start:win_end].lower()
        rel_pos = pos - win_start

        def _min_dist(cues: tuple[str, ...], text: str = local, anchor: int = rel_pos) -> int | None:
            dists = [abs(anchor - m.start()) for cue in cues for m in re.finditer(re.escape(cue), text)]
            return min(dists) if dists else None

        new_dist = _min_dist(new_cues)
        former_dist = _min_dist(former_cues)
        if new_dist is not None and (former_dist is None or new_dist < former_dist) and new_auditor is None:
            new_auditor = name
        elif former_dist is not None and (new_dist is None or former_dist <= new_dist) and former_auditor is None:
            former_auditor = name

    if former_auditor is None and found_ordered:
        for _, cand in found_ordered:
            if cand.lower() != (new_auditor or "").lower():
                former_auditor = cand
                break
    if new_auditor is None and len(found_ordered) > 1:
        for _, cand in found_ordered:
            if cand.lower() != (former_auditor or "").lower():
                new_auditor = cand
                break

    identity = former_auditor or new_auditor
    return identity, former_auditor, new_auditor


def parse_item_401_disclosure(raw_html_or_text: str) -> dict[str, Any]:
    cleaned = clean_sec_html_text(raw_html_or_text)
    section = _extract_item_section(cleaned, "4.01")
    lower = section.lower()

    identity, former_auditor, new_auditor = _extract_auditor_names(section)

    masked_declined = _strip_negated_phrases(
        lower,
        [r"\b(?:did|has|had)\s+not\s+declin(?:e|ed)\b", r"\bneither\s+resigned\s+nor\s+declined\b"],
    )
    masked_resigned = _strip_negated_phrases(
        lower,
        [
            r"\b(?:did|has|had)\s+not\s+resign(?:ed)?\b",
            r"\bneither\s+resigned\s+nor\s+declined\b",
            r"\bnot\s+(?:a\s+)?resignation\b",
        ],
    )

    declined_patterns = (
        r"\bdeclined\s+to\s+stand\s+for\s+re-?election\b",
        r"\bdeclined\s+re-?appointment\b",
        r"\bchose\s+not\s+to\s+stand\s+for\s+re-?appointment\b",
        r"\bwill\s+not\s+stand\s+for\s+re-?election\b",
    )
    resignation_patterns = (
        r"\bresigned\b",
        r"\btendered\s+(?:its|their)\s+resignation\b",
        r"\bnotice\s+of\s+resignation\b",
        r"\bnotified\s+.{0,80}\bthat\s+it\s+(?:is\s+resigning|resigns|has\s+resigned)\b",
    )
    dismissal_patterns = (
        r"\bdismissed\b",
        r"\bdismissal\b",
        r"\bterminated\s+the\s+engagement\b",
        r"\bapproved\s+the\s+dismissal\b",
        r"\bdischarged\b",
        r"\bnot\s+re-?appointed\b",
        r"\bdid\s+not\s+re-?appoint\b",
        r"\bdecision\s+to\s+dismiss\b",
        r"\breplaced\s+.{0,50}\bas\s+(?:the\s+)?(?:company'?s\s+)?independent\b",
    )

    is_declined = any(re.search(pat, masked_declined) for pat in declined_patterns)
    is_resigned = any(re.search(pat, masked_resigned) for pat in resignation_patterns)
    is_dismissed = any(re.search(pat, lower) for pat in dismissal_patterns)

    if is_declined:
        classification = "DECLINED_REAPPOINTMENT"
    elif is_resigned:
        classification = "RESIGNATION"
    elif is_dismissed:
        classification = "DISMISSAL"
    else:
        classification = "UNSPECIFIED_CHANGE"

    sentences = [s.strip() for s in re.split(r"(?<=[.!?])\s+", section) if s.strip()]
    disagreement_indicator = False
    reportable_events: list[str] = []

    no_disagree_re = re.compile(
        r"\b(?:there\s+(?:were|was|have\s+been)\s+no\s+disagreements?|"
        r"no\s+disagreements?\s+(?:with|between|on)|"
        r"did\s+not\s+have\s+any\s+disagreements?|"
        r"without\s+(?:any\s+)?disagreements?)\b",
        re.I,
    )
    pos_disagree_re = re.compile(
        r"\b(?:there\s+(?:were|was)\s+(?:a\s+)?disagreements?|"
        r"had\s+(?:a\s+)?disagreements?\s+with|"
        r"disagreed\s+with|"
        r"except\s+(?:for|as)\s+.{0,80}\bdisagreements?)\b",
        re.I,
    )
    for sent in sentences:
        has_neg = bool(no_disagree_re.search(sent))
        has_pos = bool(pos_disagree_re.search(sent))
        if has_pos and not (has_neg and "except" not in sent.lower()):
            disagreement_indicator = True
            break
        if "disagreement" in sent.lower() and not has_neg and "whether or not" not in sent.lower():
            disagreement_indicator = True
            break

    no_rep_re = re.compile(
        r"\b(?:there\s+(?:were|was|have\s+been)\s+no\s+[\"']?reportable\s+events?[\"']?|"
        r"no\s+[\"']?reportable\s+events?[\"']?\s+(?:occurred|existed|under|as\s+defined)|"
        r"no\s+other\s+[\"']?reportable\s+events?[\"']?)\b",
        re.I,
    )
    pos_rep_cues = (
        ("reportable_event", re.compile(r"\breportable\s+events?\b", re.I)),
        ("material_weakness", re.compile(r"\bmaterial\s+weakness(?:es)?\b", re.I)),
        ("adverse_opinion", re.compile(r"\badverse\s+opinion\b", re.I)),
        ("disclaimer_of_opinion", re.compile(r"\bdisclaimer\s+of\s+opinion\b", re.I)),
        ("scope_limitation", re.compile(r"\bscope\s+limitation\b", re.I)),
        ("unable_to_rely", re.compile(r"\bunable\s+to\s+rely\s+on\s+management\b", re.I)),
    )
    for sent in sentences:
        neg_rep = bool(no_rep_re.search(sent))
        for label, pat in pos_rep_cues:
            if not pat.search(sent):
                continue
            if label == "reportable_event" and neg_rep and "except" not in sent.lower():
                continue
            if label not in reportable_events:
                reportable_events.append(label)

    return {
        "classification": classification,
        "auditor_identity": identity,
        "former_auditor": former_auditor,
        "new_auditor": new_auditor,
        "disagreement_indicator": disagreement_indicator,
        "reportable_events": reportable_events,
        "reportable_events_indicator": bool(reportable_events),
        "section_excerpt": section[:500],
    }


def detect_us_auditor_resignation(
    filings: Sequence[UsFilingRecord],
    *,
    as_of_utc: datetime,
    rule: RuleConfigRecord | None = None,
    rules: Sequence[RuleConfigRecord] | Mapping[str, RuleConfigRecord] | None = None,
    html_documents: Mapping[str, str | bytes] | None = None,
    doc_fetcher: "UsDocumentFetcher | None" = None,
    db_session: Session | None = None,
) -> list[Step1ForensicFlag]:
    cutoff_utc = ensure_utc(as_of_utc)
    active_rule = _resolve_rule(FLAG_US_AUDITOR_RESIGNATION, as_of_utc=cutoff_utc, rules=rules, rule=rule)
    item_codes = {str(x).strip().lower() for x in active_rule.parameters.get("item_codes", ["4.01"])}
    sev_map = active_rule.parameters.get("severity_by_classification", {})

    flags: list[Step1ForensicFlag] = []
    for filing in sorted(filings, key=lambda f: (ensure_utc(f.filed_at_utc), f.accession_number)):
        filed_utc = ensure_utc(filing.filed_at_utc)
        if filed_utc > cutoff_utc:
            continue
        form = filing.filing_type.strip().upper()
        if form not in ("8-K", "8-K/A"):
            continue
        items = _extract_sec_items(filing.document_metadata)
        if not (items & item_codes):
            continue

        raw_text_or_bytes: str | bytes | None = None
        doc_ref = filing.raw_payload_reference
        doc_sha = filing.payload_sha256
        doc_url = filing.source_url or build_sec_document_url(
            filing.cik,
            filing.accession_number,
            str(filing.document_metadata.get("primary_document") or "") or None,
        )
        fetch_error: str | None = None

        if html_documents and filing.accession_number in html_documents:
            raw_text_or_bytes = html_documents[filing.accession_number]
        elif isinstance(filing.document_metadata.get("primary_text"), str):
            raw_text_or_bytes = str(filing.document_metadata["primary_text"])
        elif doc_fetcher is not None and doc_url and not doc_url.endswith("/index.json"):
            fetched, f_ref, f_sha, f_err = doc_fetcher.fetch_document_bytes(
                url=doc_url,
                category=f"item401_{_normalize_cik10(filing.cik)}",
                ext="htm",
            )
            if fetched is not None and f_ref and f_sha:
                raw_text_or_bytes = fetched
                doc_ref = f_ref
                doc_sha = f_sha
            else:
                fetch_error = f_err

        if isinstance(raw_text_or_bytes, bytes):
            decoded = raw_text_or_bytes.decode("utf-8", errors="replace")
        elif isinstance(raw_text_or_bytes, str):
            decoded = raw_text_or_bytes
        else:
            decoded = ""

        next_open = (
            ensure_utc(filing.next_exec_session_open_utc)
            if filing.next_exec_session_open_utc >= filed_utc
            else _safe_map_exec_open(filed_utc, filing.exchange, db_session=db_session)
        )

        if not decoded.strip():
            status: Step1FlagStatus = "SOURCE_UNAVAILABLE" if fetch_error else "INDETERMINATE"
            classification = "UNSPECIFIED_CHANGE"
            parsed: dict[str, Any] = {
                "classification": classification,
                "auditor_identity": None,
                "former_auditor": None,
                "new_auditor": None,
                "disagreement_indicator": False,
                "reportable_events": [],
                "reportable_events_indicator": False,
                "fetch_error": fetch_error or "Primary Item 4.01 document unavailable",
            }
            severity_level: Step1SeverityLevel = "MEDIUM"
            severity_score = Decimal("40.000000")
        else:
            parsed = parse_item_401_disclosure(decoded)
            classification = str(parsed["classification"])
            disagreement = bool(parsed["disagreement_indicator"])
            has_rep_events = bool(parsed["reportable_events_indicator"])

            if classification in ("RESIGNATION", "DECLINED_REAPPOINTMENT"):
                status = "ACTIVE"
                if disagreement or has_rep_events:
                    severity_level = "CRITICAL"
                    severity_score = Decimal("95.000000")
                else:
                    severity_level = _coerce_severity(sev_map.get(classification), "HIGH")
                    severity_score = Decimal("75.000000")
            elif disagreement or has_rep_events:
                status = "ACTIVE"
                severity_level = _coerce_severity(sev_map.get("DISAGREEMENT_OR_REPORTABLE"), "CRITICAL")
                severity_score = Decimal("90.000000")
            elif classification == "DISMISSAL":
                status = "CLEARED"
                severity_level = _coerce_severity(sev_map.get("DISMISSAL"), "LOW")
                severity_score = Decimal("15.000000")
            else:
                status = "ACTIVE"
                severity_level = _coerce_severity(sev_map.get("UNSPECIFIED_CHANGE"), "MEDIUM")
                severity_score = Decimal("50.000000")

        ev_ref = EvidenceRef(
            raw_payload_reference=doc_ref,
            payload_sha256=doc_sha,
            source_provider=filing.source_provider,
            source_record_id=filing.source_record_id[:192],
            source_ref=doc_url,
            filed_at_utc=filed_utc,
            source_published_at=ensure_utc(filing.source_published_at),
            source_timezone=filing.source_timezone,
            next_exec_session_open_utc=next_open,
            reporting_period_end=filing.reporting_period_end,
            filing_id=filing.filing_id,
            source_url=doc_url,
        )
        details: dict[str, Any] = {
            "cik": _normalize_cik10(filing.cik),
            "form": form,
            "accession_number": filing.accession_number,
            "items": sorted(items),
            "classification": parsed["classification"],
            "auditor_identity": parsed["auditor_identity"],
            "former_auditor": parsed["former_auditor"],
            "new_auditor": parsed["new_auditor"],
            "disagreement_indicator": parsed["disagreement_indicator"],
            "reportable_events": parsed["reportable_events"],
            "reportable_events_indicator": parsed["reportable_events_indicator"],
        }
        if "section_excerpt" in parsed:
            details["section_excerpt"] = parsed["section_excerpt"]
        if "fetch_error" in parsed:
            details["fetch_error"] = parsed["fetch_error"]

        evidence = build_provenance_evidence(ev_ref, details=details)
        summary = format_evidence_summary(
            FLAG_US_AUDITOR_RESIGNATION,
            [
                f"SEC {form} Item 4.01 ({filing.accession_number})",
                f"classification={parsed['classification']}",
                f"auditor={parsed['auditor_identity'] or 'UNKNOWN'}",
                f"disagreements={parsed['disagreement_indicator']}",
                f"reportable_events={len(parsed['reportable_events'])}",
            ],
        )

        flags.append(
            Step1ForensicFlag(
                entity_id=filing.entity_id,
                filing_id=filing.filing_id,
                flag_type=FLAG_US_AUDITOR_RESIGNATION,
                market="US",
                exchange=filing.exchange,
                rule_id=active_rule.rule_id,
                rule_version=active_rule.rule_version,
                detector_version=active_rule.detector_version,
                category=active_rule.category,
                severity_score=severity_score,
                severity_level=severity_level,
                metric_value=None,
                threshold_value=active_rule.threshold_value,
                metric_unit=active_rule.metric_unit,
                filed_at_utc=filed_utc,
                source_published_at=ensure_utc(filing.source_published_at),
                source_timezone=filing.source_timezone,
                next_exec_session_open_utc=next_open,
                reporting_period_end=filing.reporting_period_end,
                source_ref=doc_url,
                source_record_id=filing.source_record_id[:192],
                source_provider=filing.source_provider,
                payload_sha256=doc_sha,
                evidence=evidence,
                evidence_summary=summary,
                flag_status=status,
            )
        )

    return flags


def parse_restatement_disclosure(raw_html_or_text: str, *, form: str, has_item_402: bool) -> dict[str, Any]:
    if has_item_402 and form in ("8-K", "8-K/A"):
        cleaned = clean_sec_html_text(raw_html_or_text) if raw_html_or_text.strip() else ""
        section = _extract_item_section(cleaned, "4.02") if cleaned else ""
        subsection = (
            "4.02(b)"
            if "4.02(b)" in section.lower()
            else ("4.02(a)" if "4.02(a)" in section.lower() else "4.02")
        )
        return {
            "classification": "NON_RELIANCE_4_02",
            "subsection": subsection,
            "is_non_reliance": True,
            "matched_cues": ["item_4_02"],
            "section_excerpt": section[:500] if section else None,
        }

    cleaned = clean_sec_html_text(raw_html_or_text)
    section = _extract_explanatory_section(cleaned)
    lower = section.lower()

    non_restatement_cues = (
        r"\bno\s+changes\s+(?:are\s+hereby|have\s+been)\s+made\s+to\s+the\s+(?:registrant'?s\s+)?financial\s+statements\b",
        r"\bdoes\s+not\s+(?:change|modify|amend|restate)\s+any\s+previously\s+reported\s+financial\b",
        r"\bno\s+(?:other\s+)?changes\s+(?:are|have\s+been)\s+made\s+to\s+(?:the\s+)?original\s+(?:form|filing)\b",
        r"\bsolely\s+(?:to\s+(?:file|furnish|include|provide|correct\s+(?:an?\s+)?(?:typographical|formatting|cover\s+page|xbrl|exhibit)))\b",
        r"\bsolely\s+to\s+address\s+technical\s+issues\b",
        r"\bsolely\s+to\s+include\s+part\s+iii\b",
        r"\bcover\s+page\b.{0,120}\b(?:no\s+changes|typographical)\b",
    )
    has_non_restatement_guard = any(re.search(pat, lower) for pat in non_restatement_cues)

    masked_for_restatement = _strip_negated_phrases(
        lower,
        [
            r"\bdoes\s+not\s+(?:constitute|require|involve)\s+a\s+restatement\b",
            r"\bno\s+restatement\b",
            r"\bnot\s+a\s+restatement\b",
            r"\bnot\s+require\s+restatement\b",
        ],
    )

    big_r_patterns = (
        ("non_reliance", r"\b(?:non-?reliance|should\s+(?:no\s+longer|not)\s+be\s+relied\s+upon)\b"),
        (
            "restatement_statement",
            r"\b(?:restatement\s+of\s+(?:previously\s+issued|prior|the)\s+(?:consolidated\s+)?financial\s+statements|"
            r"restate\s+(?:its\s+)?previously\s+issued|"
            r"restating\s+(?:its\s+)?(?:previously\s+issued|financial\s+statements)|"
            r"financial\s+statements\s+(?:have\s+been|are\s+being)\s+restated|"
            r"as\s+restated\b)",
        ),
        ("item_4_02_ref", r"\bitem\s+4\.02\b"),
    )
    correction_patterns = (
        ("immaterial_revision", r"\bimmaterial\s+revision\b"),
        ("revision_previously_issued", r"\brevis(?:e|ion\s+of)\s+previously\s+issued\s+financial\b"),
        ("out_of_period", r"\bout-of-period\s+adjustment\b"),
        ("accounting_error", r"\b(?:accounting\s+error|error\s+correction|correction\s+of\s+(?:an\s+)?error)\b"),
        ("restatement_generic", r"\brestatement\b"),
    )

    big_r_hits = [name for name, pat in big_r_patterns if re.search(pat, masked_for_restatement)]
    corr_hits = [name for name, pat in correction_patterns if re.search(pat, masked_for_restatement)]

    if has_non_restatement_guard:
        classification = "NON_RESTATEMENT_AMENDMENT"
        matched_cues = ["explanatory_note_no_financial_change"]
    elif big_r_hits:
        classification = "RESTATEMENT_ANNOUNCEMENT"
        matched_cues = big_r_hits
    elif corr_hits:
        classification = "ACCOUNTING_CORRECTION"
        matched_cues = corr_hits
    else:
        classification = "NON_RESTATEMENT_AMENDMENT"
        matched_cues = ["explanatory_note_non_restatement"]

    return {
        "classification": classification,
        "subsection": None,
        "is_non_reliance": classification in ("NON_RELIANCE_4_02", "RESTATEMENT_ANNOUNCEMENT"),
        "matched_cues": matched_cues,
        "section_excerpt": section[:500],
    }


def _find_original_filing_for_amendment(
    amended: UsFilingRecord,
    all_filings: Sequence[UsFilingRecord],
) -> UsFilingRecord | None:
    form = amended.filing_type.strip().upper()
    if not form.endswith("/A"):
        return None
    base_form = form[:-2]
    amended_filed = ensure_utc(amended.filed_at_utc)
    prior_candidates = [
        f
        for f in all_filings
        if f.entity_id == amended.entity_id
        and f.filing_type.strip().upper() == base_form
        and ensure_utc(f.filed_at_utc) < amended_filed
    ]
    if not prior_candidates:
        return None
    if amended.reporting_period_end is not None:
        exact_period = [f for f in prior_candidates if f.reporting_period_end == amended.reporting_period_end]
        if exact_period:
            exact_period.sort(key=lambda f: ensure_utc(f.filed_at_utc), reverse=True)
            return exact_period[0]
    prior_candidates.sort(key=lambda f: ensure_utc(f.filed_at_utc), reverse=True)
    return prior_candidates[0]


def detect_us_accounting_restatement(
    filings: Sequence[UsFilingRecord],
    *,
    as_of_utc: datetime,
    rule: RuleConfigRecord | None = None,
    rules: Sequence[RuleConfigRecord] | Mapping[str, RuleConfigRecord] | None = None,
    html_documents: Mapping[str, str | bytes] | None = None,
    doc_fetcher: "UsDocumentFetcher | None" = None,
    db_session: Session | None = None,
) -> list[Step1ForensicFlag]:
    cutoff_utc = ensure_utc(as_of_utc)
    active_rule = _resolve_rule(FLAG_US_ACCOUNTING_RESTATEMENT, as_of_utc=cutoff_utc, rules=rules, rule=rule)
    item_codes = {str(x).strip().lower() for x in active_rule.parameters.get("item_codes", ["4.02"])}
    amendment_forms = {
        str(x).strip().upper() for x in active_rule.parameters.get("amendment_forms", ["10-K/A", "10-Q/A"])
    }
    sev_map = active_rule.parameters.get("severity_by_classification", {})

    ordered = sorted(filings, key=lambda f: (ensure_utc(f.filed_at_utc), f.accession_number))
    flags: list[Step1ForensicFlag] = []

    for filing in ordered:
        filed_utc = ensure_utc(filing.filed_at_utc)
        if filed_utc > cutoff_utc:
            continue
        form = filing.filing_type.strip().upper()
        items = _extract_sec_items(filing.document_metadata)
        has_402 = bool(items & item_codes)
        is_8k_402 = form in ("8-K", "8-K/A") and has_402
        is_period_amendment = form in amendment_forms
        if not is_8k_402 and not is_period_amendment:
            continue

        raw_text_or_bytes: str | bytes | None = None
        doc_ref = filing.raw_payload_reference
        doc_sha = filing.payload_sha256
        doc_url = filing.source_url or build_sec_document_url(
            filing.cik,
            filing.accession_number,
            str(filing.document_metadata.get("primary_document") or "") or None,
        )
        fetch_error: str | None = None

        if html_documents and filing.accession_number in html_documents:
            raw_text_or_bytes = html_documents[filing.accession_number]
        elif isinstance(filing.document_metadata.get("primary_text"), str):
            raw_text_or_bytes = str(filing.document_metadata["primary_text"])
        elif doc_fetcher is not None and doc_url and not doc_url.endswith("/index.json"):
            category_prefix = "item402" if is_8k_402 else "amendment"
            fetched, f_ref, f_sha, f_err = doc_fetcher.fetch_document_bytes(
                url=doc_url,
                category=f"{category_prefix}_{_normalize_cik10(filing.cik)}",
                ext="htm",
            )
            if fetched is not None and f_ref and f_sha:
                raw_text_or_bytes = fetched
                doc_ref = f_ref
                doc_sha = f_sha
            else:
                fetch_error = f_err

        if isinstance(raw_text_or_bytes, bytes):
            decoded = raw_text_or_bytes.decode("utf-8", errors="replace")
        elif isinstance(raw_text_or_bytes, str):
            decoded = raw_text_or_bytes
        else:
            decoded = ""

        next_open = (
            ensure_utc(filing.next_exec_session_open_utc)
            if filing.next_exec_session_open_utc >= filed_utc
            else _safe_map_exec_open(filed_utc, filing.exchange, db_session=db_session)
        )

        if is_8k_402:
            parsed = parse_restatement_disclosure(decoded, form=form, has_item_402=True)
            classification = str(parsed["classification"])
            status: Step1FlagStatus = "ACTIVE"
            severity_level = _coerce_severity(sev_map.get(classification), "CRITICAL")
            severity_score = Decimal("95.000000")
        elif not decoded.strip():
            explicit_restatement = filing.document_metadata.get("is_restatement")
            if explicit_restatement is True:
                classification = "RESTATEMENT_ANNOUNCEMENT"
                status = "ACTIVE"
                severity_level = _coerce_severity(sev_map.get(classification), "HIGH")
                severity_score = Decimal("80.000000")
                parsed = {
                    "classification": classification,
                    "subsection": None,
                    "is_non_reliance": True,
                    "matched_cues": ["metadata_is_restatement"],
                }
            elif explicit_restatement is False:
                classification = "NON_RESTATEMENT_AMENDMENT"
                status = "CLEARED"
                severity_level = _coerce_severity(sev_map.get(classification), "LOW")
                severity_score = Decimal("15.000000")
                parsed = {
                    "classification": classification,
                    "subsection": None,
                    "is_non_reliance": False,
                    "matched_cues": ["metadata_non_restatement"],
                }
            else:
                classification = "UNVERIFIED_AMENDMENT"
                status = "SOURCE_UNAVAILABLE" if fetch_error else "INDETERMINATE"
                severity_level = "LOW"
                severity_score = Decimal("25.000000")
                parsed = {
                    "classification": classification,
                    "subsection": None,
                    "is_non_reliance": False,
                    "matched_cues": [],
                    "fetch_error": (
                        fetch_error or "Amendment primary document unavailable for explanatory note inspection"
                    ),
                }
        else:
            parsed = parse_restatement_disclosure(decoded, form=form, has_item_402=False)
            classification = str(parsed["classification"])
            if classification == "RESTATEMENT_ANNOUNCEMENT":
                status = "ACTIVE"
                severity_level = _coerce_severity(sev_map.get(classification), "HIGH")
                severity_score = Decimal("80.000000")
            elif classification == "ACCOUNTING_CORRECTION":
                status = "ACTIVE"
                severity_level = _coerce_severity(sev_map.get(classification), "MEDIUM")
                severity_score = Decimal("55.000000")
            else:
                status = "CLEARED"
                severity_level = _coerce_severity(sev_map.get("NON_RESTATEMENT_AMENDMENT"), "LOW")
                severity_score = Decimal("15.000000")

        original = _find_original_filing_for_amendment(filing, ordered)
        original_url: str | None = None
        if original is not None:
            original_url = original.source_url or build_sec_document_url(
                original.cik,
                original.accession_number,
                str(original.document_metadata.get("primary_document") or "") or None,
            )

        ev_ref = EvidenceRef(
            raw_payload_reference=doc_ref,
            payload_sha256=doc_sha,
            source_provider=filing.source_provider,
            source_record_id=filing.source_record_id[:192],
            source_ref=doc_url,
            filed_at_utc=filed_utc,
            source_published_at=ensure_utc(filing.source_published_at),
            source_timezone=filing.source_timezone,
            next_exec_session_open_utc=next_open,
            reporting_period_end=filing.reporting_period_end,
            filing_id=filing.filing_id,
            source_url=doc_url,
        )
        details: dict[str, Any] = {
            "cik": _normalize_cik10(filing.cik),
            "form": form,
            "accession_number": filing.accession_number,
            "classification": classification,
            "subsection": parsed.get("subsection"),
            "is_non_reliance": parsed.get("is_non_reliance"),
            "matched_cues": parsed.get("matched_cues", []),
            "items": sorted(items),
            "amended_filing_accession": filing.accession_number if form.endswith("/A") else None,
            "amended_filing_url": doc_url if form.endswith("/A") else None,
            "original_filing_accession": original.accession_number if original is not None else None,
            "original_filing_url": original_url,
            "original_filed_at_utc": ensure_utc(original.filed_at_utc).isoformat() if original is not None else None,
        }
        if parsed.get("section_excerpt"):
            details["section_excerpt"] = parsed["section_excerpt"]
        if parsed.get("fetch_error"):
            details["fetch_error"] = parsed["fetch_error"]

        evidence = build_provenance_evidence(ev_ref, details=details)
        summary = format_evidence_summary(
            FLAG_US_ACCOUNTING_RESTATEMENT,
            [
                f"SEC {form} ({filing.accession_number})",
                f"classification={classification}",
                f"original={original.accession_number if original is not None else 'NONE'}",
            ],
        )

        flags.append(
            Step1ForensicFlag(
                entity_id=filing.entity_id,
                filing_id=filing.filing_id,
                flag_type=FLAG_US_ACCOUNTING_RESTATEMENT,
                market="US",
                exchange=filing.exchange,
                rule_id=active_rule.rule_id,
                rule_version=active_rule.rule_version,
                detector_version=active_rule.detector_version,
                category=active_rule.category,
                severity_score=severity_score,
                severity_level=severity_level,
                metric_value=None,
                threshold_value=active_rule.threshold_value,
                metric_unit=active_rule.metric_unit,
                filed_at_utc=filed_utc,
                source_published_at=ensure_utc(filing.source_published_at),
                source_timezone=filing.source_timezone,
                next_exec_session_open_utc=next_open,
                reporting_period_end=filing.reporting_period_end,
                source_ref=doc_url,
                source_record_id=filing.source_record_id[:192],
                source_provider=filing.source_provider,
                payload_sha256=doc_sha,
                evidence=evidence,
                evidence_summary=summary,
                flag_status=status,
            )
        )

    return flags


def parse_form4_xml(
    xml_bytes: bytes | str,
    *,
    filing: UsFilingRecord,
    raw_payload_reference: str,
    payload_sha256: str,
    source_url: str,
) -> Form4ParseOutcome:
    payload = xml_bytes.encode("utf-8") if isinstance(xml_bytes, str) else xml_bytes
    root = ET.fromstring(payload)

    doc_type = (root.findtext("documentType") or filing.filing_type).strip().upper()
    orig_sub_date = _parse_iso_date(root.findtext("dateOfOriginalSubmission"))
    raw_issuer_cik = (root.findtext("./issuer/issuerCik") or "").strip()
    expected_cik = _normalize_cik10(filing.cik)
    issuer_cik_norm: str | None = None
    if raw_issuer_cik:
        try:
            issuer_cik_norm = _normalize_cik10(raw_issuer_cik)
        except ValueError:
            issuer_cik_norm = None

    cik_matches = issuer_cik_norm is None or issuer_cik_norm == expected_cik
    doc_10b5_1 = _is_truthy_xml_flag(root.findtext("aff10b5One"))

    owners: list[tuple[str, str | None, str, tuple[str, ...], str | None, bool]] = []
    for owner_el in root.findall("./reportingOwner"):
        raw_ocik = (owner_el.findtext("./reportingOwnerId/rptOwnerCik") or "").strip()
        owner_cik: str | None = None
        if raw_ocik:
            try:
                owner_cik = _normalize_cik10(raw_ocik)
            except ValueError:
                owner_cik = None
        owner_name = re.sub(r"\s+", " ", (owner_el.findtext("./reportingOwnerId/rptOwnerName") or "").strip())
        rel = owner_el.find("./reportingOwnerRelationship")
        roles: list[str] = []
        officer_title: str | None = None
        if rel is not None:
            if _is_truthy_xml_flag(rel.findtext("isDirector")):
                roles.append("DIRECTOR")
            if _is_truthy_xml_flag(rel.findtext("isOfficer")):
                roles.append("OFFICER")
            if _is_truthy_xml_flag(rel.findtext("isTenPercentOwner")):
                roles.append("TEN_PERCENT_OWNER")
            title_raw = (rel.findtext("officerTitle") or "").strip()
            officer_title = title_raw or None
        has_verified_role = bool(roles)
        insider_key = owner_cik or owner_name.upper() or filing.accession_number
        owners.append(
            (insider_key, owner_cik, owner_name or insider_key, tuple(roles), officer_title, has_verified_role)
        )

    if not owners:
        owners.append((filing.accession_number, None, "UNKNOWN_OWNER", (), None, False))

    primary_owner = owners[0]
    excluded: dict[str, int] = {
        "cik_mismatch": 0,
        "10b5_1": 0,
        "F": 0,
        "M_C": 0,
        "G": 0,
        "derivative": 0,
        "other_code": 0,
        "unverified_role": 0,
        "invalid_amount": 0,
    }

    if not cik_matches:
        non_deriv_count = len(root.findall("./nonDerivativeTable/nonDerivativeTransaction"))
        excluded["cik_mismatch"] += max(1, non_deriv_count)
        return Form4ParseOutcome(
            transactions=(),
            issuer_cik=issuer_cik_norm,
            cik_matches_entity=False,
            excluded_counts=excluded,
        )

    excluded["derivative"] = len(root.findall("./derivativeTable/derivativeTransaction"))
    txs: list[Form4Transaction] = []

    for tx_el in root.findall("./nonDerivativeTable/nonDerivativeTransaction"):
        tx_date = _parse_iso_date(tx_el.findtext("./transactionDate/value"))
        tx_code = (tx_el.findtext("./transactionCoding/transactionCode") or "").strip().upper()
        tx_10b5_1 = doc_10b5_1 or _is_truthy_xml_flag(tx_el.findtext("./transactionCoding/aff10b5One"))
        shares = _parse_decimal(tx_el.findtext("./transactionAmounts/transactionShares/value"))
        price = _parse_decimal(tx_el.findtext("./transactionAmounts/transactionPricePerShare/value"))
        acq_disp = (tx_el.findtext("./transactionAmounts/transactionAcquiredDisposedCode/value") or "").strip().upper()

        if tx_code == "F":
            excluded["F"] += 1
        elif tx_code in ("M", "C"):
            excluded["M_C"] += 1
        elif tx_code == "G":
            excluded["G"] += 1
        elif tx_code != "S":
            excluded["other_code"] += 1
        elif tx_10b5_1:
            excluded["10b5_1"] += 1
        elif not primary_owner[5]:
            excluded["unverified_role"] += 1
        elif tx_date is None or shares is None or shares <= Decimal("0") or acq_disp == "A":
            excluded["invalid_amount"] += 1

        if tx_date is None or shares is None or shares <= Decimal("0"):
            continue

        txs.append(
            Form4Transaction(
                entity_id=filing.entity_id,
                filing_id=filing.filing_id,
                issuer_cik=issuer_cik_norm or expected_cik,
                accession_number=filing.accession_number,
                document_type=doc_type,
                filed_at_utc=ensure_utc(filing.filed_at_utc),
                source_published_at=ensure_utc(filing.source_published_at),
                next_exec_session_open_utc=ensure_utc(filing.next_exec_session_open_utc),
                date_of_original_submission=orig_sub_date,
                insider_key=primary_owner[0],
                insider_cik=primary_owner[1],
                insider_name=primary_owner[2],
                roles=primary_owner[3],
                officer_title=primary_owner[4],
                has_verified_role=primary_owner[5],
                transaction_date=tx_date,
                transaction_code=tx_code,
                shares=shares,
                price_per_share=price,
                acquired_disposed=acq_disp,
                is_10b5_1=tx_10b5_1,
                is_non_derivative=True,
                source_url=source_url,
                raw_payload_reference=raw_payload_reference,
                payload_sha256=payload_sha256,
            )
        )

    return Form4ParseOutcome(
        transactions=tuple(txs),
        issuer_cik=issuer_cik_norm,
        cik_matches_entity=True,
        excluded_counts=excluded,
    )


def _select_candidate_form4_filings(
    filings: Sequence[UsFilingRecord],
    *,
    cutoff_utc: datetime,
    window_days: int,
    min_insiders: int,
) -> list[UsFilingRecord]:
    form4s = sorted(
        (
            f
            for f in filings
            if f.filing_type.strip().upper() in ("4", "4/A") and ensure_utc(f.filed_at_utc) <= cutoff_utc
        ),
        key=lambda f: (ensure_utc(f.filed_at_utc), f.accession_number),
    )
    if len(form4s) < min_insiders:
        return []
    return form4s


def _filter_non_superseded_sales(
    transactions: Sequence[Form4Transaction],
    *,
    qualifying_codes: set[str],
    exclude_10b5_1: bool,
) -> tuple[list[Form4Transaction], int]:
    ordered = sorted(
        transactions,
        key=lambda t: (t.filed_at_utc, t.accession_number, t.transaction_date),
    )
    superseded_accessions: set[str] = set()
    superseded_tx_keys: set[tuple[str, str, date]] = set()

    for tx in ordered:
        if tx.document_type == "4/A":
            if tx.date_of_original_submission is not None:
                for prev in ordered:
                    if prev.document_type == "4" and prev.filed_at_utc < tx.filed_at_utc:
                        prev_et_date = prev.filed_at_utc.astimezone(US_EASTERN_TZ).date()
                        if prev.insider_key == tx.insider_key and prev_et_date == tx.date_of_original_submission:
                            superseded_accessions.add(prev.accession_number)
            else:
                superseded_tx_keys.add((tx.accession_number, tx.insider_key, tx.transaction_date))

    seen_dedup: set[tuple[str, str, date, str, Decimal]] = set()
    eligible: list[Form4Transaction] = []
    superseded_count = 0

    for idx, tx in enumerate(ordered):
        if tx.accession_number in superseded_accessions:
            superseded_count += 1
            continue
        if tx.document_type == "4":
            later_amendment = any(
                other.document_type == "4/A"
                and other.filed_at_utc > tx.filed_at_utc
                and other.insider_key == tx.insider_key
                and other.transaction_date == tx.transaction_date
                and other.date_of_original_submission is None
                for other in ordered[idx + 1 :]
            )
            if later_amendment:
                superseded_count += 1
                continue

        dedup_key = (tx.accession_number, tx.insider_key, tx.transaction_date, tx.transaction_code, tx.shares)
        if dedup_key in seen_dedup:
            continue
        seen_dedup.add(dedup_key)

        if not tx.is_non_derivative:
            continue
        if tx.transaction_code not in qualifying_codes:
            continue
        if tx.acquired_disposed == "A":
            continue
        if tx.shares <= Decimal("0"):
            continue
        if not tx.has_verified_role:
            continue
        if exclude_10b5_1 and tx.is_10b5_1:
            continue
        eligible.append(tx)

    return eligible, superseded_count


def detect_us_form4_cluster_selling(
    filings: Sequence[UsFilingRecord],
    *,
    as_of_utc: datetime,
    rule: RuleConfigRecord | None = None,
    rules: Sequence[RuleConfigRecord] | Mapping[str, RuleConfigRecord] | None = None,
    xml_documents: Mapping[str, bytes | str] | None = None,
    doc_fetcher: "UsDocumentFetcher | None" = None,
    db_session: Session | None = None,
    fetch_all_when_large: bool = False,
) -> list[Step1ForensicFlag]:
    cutoff_utc = ensure_utc(as_of_utc)
    active_rule = _resolve_rule(FLAG_US_FORM4_CLUSTER_SELL, as_of_utc=cutoff_utc, rules=rules, rule=rule)
    window_days = int(active_rule.parameters.get("window_days", 14))
    min_insiders = int(active_rule.parameters.get("min_distinct_insiders", 3))
    qualifying_codes = {
        str(c).strip().upper() for c in active_rule.parameters.get("qualifying_transaction_codes", ["S"])
    }
    exclude_10b5_1 = bool(active_rule.parameters.get("exclude_10b5_1", True))

    form4s = _select_candidate_form4_filings(
        filings,
        cutoff_utc=cutoff_utc,
        window_days=window_days,
        min_insiders=min_insiders,
    )
    if not form4s:
        return []

    if doc_fetcher is not None and not fetch_all_when_large and len(form4s) > 25:
        anchor_dates = [
            f.reporting_period_end or ensure_utc(f.filed_at_utc).astimezone(US_EASTERN_TZ).date()
            for f in form4s
        ]
        keep_indices: set[int] = set()
        for _i, d_i in enumerate(anchor_dates):
            nearby = [j for j, d_j in enumerate(anchor_dates) if abs((d_j - d_i).days) <= max(window_days * 3, 45)]
            if len(nearby) >= min_insiders:
                keep_indices.update(nearby)
        form4s = [f for idx, f in enumerate(form4s) if idx in keep_indices]
        if len(form4s) < min_insiders:
            return []

    all_txs: list[Form4Transaction] = []
    agg_excluded: dict[str, int] = {
        "cik_mismatch": 0,
        "10b5_1": 0,
        "F": 0,
        "M_C": 0,
        "G": 0,
        "derivative": 0,
        "other_code": 0,
        "unverified_role": 0,
        "invalid_amount": 0,
        "superseded": 0,
    }

    for filing in form4s:
        xml_payload: bytes | str | None = None
        xml_ref = filing.raw_payload_reference
        xml_sha = filing.payload_sha256
        xml_url = build_raw_form4_xml_url(filing) or filing.source_url or build_sec_document_url(
            filing.cik, filing.accession_number, None
        )

        if xml_documents and filing.accession_number in xml_documents:
            xml_payload = xml_documents[filing.accession_number]
        elif isinstance(filing.document_metadata.get("form4_xml"), (str, bytes)):
            xml_payload = filing.document_metadata["form4_xml"]
        elif doc_fetcher is not None:
            raw_url = build_raw_form4_xml_url(filing)
            if raw_url:
                fetched, f_ref, f_sha, _ = doc_fetcher.fetch_document_bytes(
                    url=raw_url,
                    category=f"form4_{_normalize_cik10(filing.cik)}",
                    ext="xml",
                    existing_ref=str(filing.document_metadata.get("form4_xml_ref") or "") or None,
                    existing_sha256=str(filing.document_metadata.get("form4_xml_sha256") or "") or None,
                )
                if fetched is not None and f_ref and f_sha:
                    xml_payload = fetched
                    xml_ref = f_ref
                    xml_sha = f_sha
                    xml_url = raw_url

        if xml_payload is None:
            continue

        try:
            outcome = parse_form4_xml(
                xml_payload,
                filing=filing,
                raw_payload_reference=xml_ref,
                payload_sha256=xml_sha,
                source_url=xml_url,
            )
        except ET.ParseError:
            continue

        for k, v in outcome.excluded_counts.items():
            agg_excluded[k] = agg_excluded.get(k, 0) + v
        all_txs.extend(outcome.transactions)

    eligible_sales, superseded_count = _filter_non_superseded_sales(
        all_txs,
        qualifying_codes=qualifying_codes,
        exclude_10b5_1=exclude_10b5_1,
    )
    agg_excluded["superseded"] = superseded_count
    if len(eligible_sales) < min_insiders:
        return []

    ordered_sales = sorted(
        eligible_sales,
        key=lambda t: (t.filed_at_utc, t.transaction_date, t.accession_number),
    )

    flags: list[Step1ForensicFlag] = []
    seen_so_far: list[Form4Transaction] = []
    last_cluster_filed_at: datetime | None = None
    last_cluster_max_tx_date: date | None = None
    window_delta = timedelta(days=window_days)

    for tx_cur in ordered_sales:
        seen_so_far.append(tx_cur)
        candidate_starts = sorted(
            {
                t.transaction_date
                for t in seen_so_far
                if tx_cur.transaction_date - window_delta <= t.transaction_date <= tx_cur.transaction_date
            }
        )
        best_window: list[Form4Transaction] = []
        best_insiders: set[str] = set()
        for w_start in candidate_starts:
            w_end = w_start + window_delta
            if not (w_start <= tx_cur.transaction_date <= w_end):
                continue
            in_win = [t for t in seen_so_far if w_start <= t.transaction_date <= w_end]
            insiders_in_win = {t.insider_key for t in in_win}
            if len(insiders_in_win) > len(best_insiders) or (
                len(insiders_in_win) == len(best_insiders) and len(in_win) > len(best_window)
            ):
                best_insiders = insiders_in_win
                best_window = in_win

        if len(best_insiders) < min_insiders:
            continue

        cluster_filed_utc = max(t.filed_at_utc for t in best_window)
        cluster_max_tx_date = max(t.transaction_date for t in best_window)
        cluster_min_tx_date = min(t.transaction_date for t in best_window)

        if (
            last_cluster_filed_at is not None
            and last_cluster_max_tx_date is not None
            and (cluster_filed_utc - last_cluster_filed_at) <= window_delta
            and (cluster_max_tx_date - last_cluster_max_tx_date) <= window_delta
        ):
            continue

        last_cluster_filed_at = cluster_filed_utc
        last_cluster_max_tx_date = cluster_max_tx_date

        trigger_tx = max(best_window, key=lambda t: (t.filed_at_utc, t.accession_number))
        next_open = _safe_map_exec_open(cluster_filed_utc, filings[0].exchange, db_session=db_session)
        distinct_count = len(best_insiders)
        total_shares = sum((t.shares for t in best_window), Decimal("0"))
        severity_level: Step1SeverityLevel = "CRITICAL" if distinct_count >= min_insiders + 2 else "HIGH"
        severity_score = _clamp_score(Decimal("75") + Decimal(str((distinct_count - min_insiders) * 10)))

        src_record_id = (
            f"{trigger_tx.accession_number}:form4_cluster:"
            f"{cluster_min_tx_date.isoformat()}:{cluster_max_tx_date.isoformat()}"
        )[:192]

        ev_ref = EvidenceRef(
            raw_payload_reference=trigger_tx.raw_payload_reference,
            payload_sha256=trigger_tx.payload_sha256,
            source_provider="sec_edgar",
            source_record_id=src_record_id,
            source_ref=trigger_tx.source_url,
            filed_at_utc=cluster_filed_utc,
            source_published_at=trigger_tx.source_published_at,
            source_timezone="America/New_York",
            next_exec_session_open_utc=next_open,
            reporting_period_end=cluster_max_tx_date,
            filing_id=trigger_tx.filing_id,
            source_url=trigger_tx.source_url,
        )
        insiders_detail = [
            {
                "insider_key": t.insider_key,
                "insider_cik": t.insider_cik,
                "insider_name": t.insider_name,
                "roles": list(t.roles),
                "officer_title": t.officer_title,
                "transaction_date": t.transaction_date.isoformat(),
                "filed_at_utc": t.filed_at_utc.isoformat(),
                "accession_number": t.accession_number,
                "shares": str(t.shares),
                "price_per_share": str(t.price_per_share) if t.price_per_share is not None else None,
            }
            for t in sorted(best_window, key=lambda x: (x.transaction_date, x.filed_at_utc, x.accession_number))
        ]
        details: dict[str, Any] = {
            "cik": trigger_tx.issuer_cik,
            "window_days": window_days,
            "min_distinct_insiders": min_insiders,
            "distinct_insiders": distinct_count,
            "qualifying_transactions_count": len(best_window),
            "total_shares_sold": str(total_shares),
            "min_transaction_date": cluster_min_tx_date.isoformat(),
            "max_transaction_date": cluster_max_tx_date.isoformat(),
            "trigger_filed_at_utc": cluster_filed_utc.isoformat(),
            "trigger_accession": trigger_tx.accession_number,
            "insiders": insiders_detail,
            "excluded_counts": agg_excluded,
        }
        evidence = build_provenance_evidence(ev_ref, details=details)
        summary = format_evidence_summary(
            FLAG_US_FORM4_CLUSTER_SELL,
            [
                f"{distinct_count} distinct insiders sold {total_shares} shares (code S, non-10b5-1)",
                f"tx_window={cluster_min_tx_date.isoformat()}..{cluster_max_tx_date.isoformat()}",
                f"trigger_filed_at_utc={cluster_filed_utc.isoformat()}",
            ],
        )

        flags.append(
            Step1ForensicFlag(
                entity_id=trigger_tx.entity_id,
                filing_id=trigger_tx.filing_id,
                flag_type=FLAG_US_FORM4_CLUSTER_SELL,
                market="US",
                exchange=filings[0].exchange,
                rule_id=active_rule.rule_id,
                rule_version=active_rule.rule_version,
                detector_version=active_rule.detector_version,
                category=active_rule.category,
                severity_score=severity_score,
                severity_level=severity_level,
                metric_value=_quantize6(distinct_count),
                threshold_value=_quantize6(min_insiders),
                metric_unit=active_rule.metric_unit or "INSIDER_COUNT",
                filed_at_utc=cluster_filed_utc,
                source_published_at=trigger_tx.source_published_at,
                source_timezone="America/New_York",
                next_exec_session_open_utc=next_open,
                reporting_period_end=cluster_max_tx_date,
                source_ref=trigger_tx.source_url,
                source_record_id=src_record_id,
                source_provider="sec_edgar",
                payload_sha256=trigger_tx.payload_sha256,
                evidence=evidence,
                evidence_summary=summary,
                flag_status="ACTIVE",
            )
        )

    return flags


def _extract_xbrl_facts(
    payload: Mapping[str, Any],
    *,
    concepts: Sequence[str],
    unit: str,
    cutoff_utc: datetime,
    cal_first_date: date,
    accn_published_map: Mapping[str, datetime] | None = None,
) -> list[XbrlFactPoint]:
    facts_root = payload.get("facts")
    if not isinstance(facts_root, Mapping):
        return []
    us_gaap = facts_root.get("us-gaap")
    if not isinstance(us_gaap, Mapping):
        return []

    out: list[XbrlFactPoint] = []
    for rank, concept in enumerate(concepts):
        concept_obj = us_gaap.get(concept)
        if not isinstance(concept_obj, Mapping):
            continue
        units = concept_obj.get("units")
        if not isinstance(units, Mapping):
            continue
        rows = units.get(unit)
        if not isinstance(rows, list):
            continue
        for item in rows:
            if not isinstance(item, Mapping):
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


def _is_annual_xbrl_fact(fact: XbrlFactPoint) -> bool:
    if fact.fp == "FY":
        return True
    if fact.start_date is not None:
        return (fact.end_date - fact.start_date).days >= 300
    return fact.form in ("10-K", "10-K/A")


def _pick_duration_fact(
    facts: Sequence[XbrlFactPoint],
    *,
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
        and (target_start is None or f.start_date is None or abs((f.start_date - target_start).days) <= 7)
    ]
    if not eligible:
        return None
    eligible.sort(
        key=lambda f: (
            0 if (anchor_accn and f.accn == anchor_accn) else 1,
            0 if (target_start is not None and f.start_date == target_start) else 1,
            -f.published_at_utc.timestamp(),
            f.concept_rank,
        )
    )
    return eligible[0]


def _pick_prior_yoy_duration_fact(
    facts: Sequence[XbrlFactPoint],
    *,
    current_end: date,
    anchor_pub_utc: datetime,
    prefer_annual: bool,
) -> XbrlFactPoint | None:
    min_prior = current_end - timedelta(days=430)
    max_prior = current_end - timedelta(days=300)
    eligible = [
        f
        for f in facts
        if min_prior <= f.end_date <= max_prior
        and f.published_at_utc <= anchor_pub_utc
        and (not prefer_annual or _is_annual_xbrl_fact(f))
    ]
    if not eligible:
        return None
    eligible.sort(
        key=lambda f: (
            f.end_date,
            f.published_at_utc,
            -f.concept_rank,
        ),
        reverse=True,
    )
    return eligible[0]


def _build_sbc_indeterminate_flag(
    *,
    entity_id: UUID,
    cik10: str,
    exchange: str,
    rule: RuleConfigRecord,
    cutoff_utc: datetime,
    source_ref: str,
    raw_payload_reference: str,
    payload_sha256: str,
    reason: str,
    missing_concepts: Sequence[str],
    period_end: date | None = None,
    accn: str | None = None,
    filed_at_utc: datetime | None = None,
    sbc_val: float | None = None,
    ocf_val: float | None = None,
    db_session: Session | None = None,
) -> Step1ForensicFlag:
    anchor_utc = ensure_utc(filed_at_utc) if filed_at_utc is not None else cutoff_utc
    next_open = _safe_map_exec_open(anchor_utc, exchange, db_session=db_session)
    record_suffix = (
        f"{period_end.isoformat()}:{accn}"
        if period_end and accn
        else f"indeterminate:{anchor_utc.date().isoformat()}"
    )
    src_record_id = f"{cik10}:sbc:{record_suffix}"[:192]
    ev_ref = EvidenceRef(
        raw_payload_reference=raw_payload_reference,
        payload_sha256=payload_sha256,
        source_provider="sec_edgar",
        source_record_id=src_record_id,
        source_ref=source_ref,
        filed_at_utc=anchor_utc,
        source_published_at=anchor_utc.astimezone(US_EASTERN_TZ),
        source_timezone="America/New_York",
        next_exec_session_open_utc=next_open,
        reporting_period_end=period_end,
        source_url=source_ref,
    )
    evidence = build_provenance_evidence(
        ev_ref,
        details={
            "cik": cik10,
            "reason": reason,
            "missing_concepts": list(missing_concepts),
            "sbc_usd": sbc_val,
            "ocf_usd": ocf_val,
        },
    )
    summary = format_evidence_summary(
        FLAG_US_SBC_DILUTION,
        [f"INDETERMINATE ({cik10}): {reason}", f"missing={','.join(missing_concepts)}"],
    )
    return Step1ForensicFlag(
        entity_id=entity_id,
        filing_id=None,
        flag_type=FLAG_US_SBC_DILUTION,
        market="US",
        exchange=exchange,
        rule_id=rule.rule_id,
        rule_version=rule.rule_version,
        detector_version=rule.detector_version,
        category=rule.category,
        severity_score=Decimal("0.000000"),
        severity_level="LOW",
        metric_value=None,
        threshold_value=rule.threshold_value,
        metric_unit=rule.metric_unit,
        filed_at_utc=anchor_utc,
        source_published_at=anchor_utc.astimezone(US_EASTERN_TZ),
        source_timezone="America/New_York",
        next_exec_session_open_utc=next_open,
        reporting_period_end=period_end,
        source_ref=source_ref,
        source_record_id=src_record_id,
        source_provider="sec_edgar",
        payload_sha256=payload_sha256,
        evidence=evidence,
        evidence_summary=summary,
        flag_status="INDETERMINATE",
    )


def detect_us_sbc_dilution(
    *,
    entity_id: UUID,
    cik: str,
    exchange: str,
    companyfacts_payload: Mapping[str, Any],
    as_of_utc: datetime,
    raw_payload_reference: str,
    payload_sha256: str,
    source_ref: str | None = None,
    rule: RuleConfigRecord | None = None,
    rules: Sequence[RuleConfigRecord] | Mapping[str, RuleConfigRecord] | None = None,
    accn_published_map: Mapping[str, datetime] | None = None,
    db_session: Session | None = None,
    include_cleared: bool = True,
) -> list[Step1ForensicFlag]:
    cutoff_utc = ensure_utc(as_of_utc)
    cik10 = _normalize_cik10(cik)
    active_rule = _resolve_rule(FLAG_US_SBC_DILUTION, as_of_utc=cutoff_utc, rules=rules, rule=rule)
    resolved_source_ref = source_ref or SEC_COMPANYFACTS_URL.format(cik10=cik10)

    canon_exch = normalize_exchange(exchange)
    cal_first_date, _ = ExchangeCalendarService().get_calendar_bounds(canon_exch)

    sbc_facts = _extract_xbrl_facts(
        companyfacts_payload,
        concepts=SBC_CONCEPTS,
        unit="USD",
        cutoff_utc=cutoff_utc,
        cal_first_date=cal_first_date,
        accn_published_map=accn_published_map,
    )
    ocf_facts = _extract_xbrl_facts(
        companyfacts_payload,
        concepts=OCF_CONCEPTS,
        unit="USD",
        cutoff_utc=cutoff_utc,
        cal_first_date=cal_first_date,
        accn_published_map=accn_published_map,
    )
    diluted_facts = _extract_xbrl_facts(
        companyfacts_payload,
        concepts=DILUTED_SHARES_CONCEPTS,
        unit="shares",
        cutoff_utc=cutoff_utc,
        cal_first_date=cal_first_date,
        accn_published_map=accn_published_map,
    )

    missing_top: list[str] = []
    if not sbc_facts:
        missing_top.append("ShareBasedCompensation")
    if not ocf_facts:
        missing_top.append("NetCashProvidedByUsedInOperatingActivities")
    if missing_top:
        return [
            _build_sbc_indeterminate_flag(
                entity_id=entity_id,
                cik10=cik10,
                exchange=canon_exch,
                rule=active_rule,
                cutoff_utc=cutoff_utc,
                source_ref=resolved_source_ref,
                raw_payload_reference=raw_payload_reference,
                payload_sha256=payload_sha256,
                reason="Missing required XBRL SBC or Operating Cash Flow facts as of cutoff",
                missing_concepts=missing_top,
                db_session=db_session,
            )
        ]

    sbc_threshold = float(active_rule.parameters.get("sbc_to_ocf_threshold", 0.25))
    share_growth_threshold = float(active_rule.parameters.get("yoy_diluted_share_growth_threshold", 0.05))

    annual_sbc = [f for f in sbc_facts if _is_annual_xbrl_fact(f)]
    base_sbc = annual_sbc if annual_sbc else sbc_facts
    dedup_sbc: dict[tuple[date, str], XbrlFactPoint] = {}
    for fact in sorted(base_sbc, key=lambda f: (f.published_at_utc, f.end_date, f.accn, f.concept_rank)):
        key = (fact.end_date, fact.accn or fact.filed_date.isoformat())
        existing = dedup_sbc.get(key)
        if existing is None or fact.concept_rank < existing.concept_rank:
            dedup_sbc[key] = fact

    flags: list[Step1ForensicFlag] = []
    matched_periods = 0

    for sbc in sorted(dedup_sbc.values(), key=lambda f: (f.published_at_utc, f.end_date)):
        anchor_pub = sbc.published_at_utc
        ocf = _pick_duration_fact(
            ocf_facts,
            target_start=sbc.start_date,
            target_end=sbc.end_date,
            anchor_pub_utc=anchor_pub,
            anchor_accn=sbc.accn,
        )
        if ocf is None:
            continue

        matched_periods += 1
        diluted_cur = _pick_duration_fact(
            diluted_facts,
            target_start=sbc.start_date,
            target_end=sbc.end_date,
            anchor_pub_utc=anchor_pub,
            anchor_accn=sbc.accn,
        )
        diluted_prev = (
            _pick_prior_yoy_duration_fact(
                diluted_facts,
                current_end=sbc.end_date,
                anchor_pub_utc=anchor_pub,
                prefer_annual=_is_annual_xbrl_fact(sbc),
            )
            if diluted_cur is not None
            else None
        )

        yoy_share_growth: float | None = None
        if diluted_cur is not None and diluted_prev is not None and diluted_prev.val > 0.0:
            yoy_share_growth = (diluted_cur.val - diluted_prev.val) / diluted_prev.val

        if ocf.val <= 0.0:
            ocf_status = "ZERO_OCF" if ocf.val == 0.0 else "NEGATIVE_OCF"
            if sbc.val <= 0.0 and yoy_share_growth is None:
                if not diluted_facts or diluted_cur is None:
                    flags.append(
                        _build_sbc_indeterminate_flag(
                            entity_id=entity_id,
                            cik10=cik10,
                            exchange=canon_exch,
                            rule=active_rule,
                            cutoff_utc=cutoff_utc,
                            source_ref=resolved_source_ref,
                            raw_payload_reference=raw_payload_reference,
                            payload_sha256=payload_sha256,
                            reason=f"{ocf_status} and missing diluted shares",
                            missing_concepts=["WeightedAverageNumberOfDilutedSharesOutstanding"],
                            period_end=sbc.end_date,
                            accn=sbc.accn,
                            filed_at_utc=anchor_pub,
                            sbc_val=sbc.val,
                            ocf_val=ocf.val,
                            db_session=db_session,
                        )
                    )
                continue

            next_open = _safe_map_exec_open(anchor_pub, canon_exch, db_session=db_session)
            src_record_id = f"{cik10}:sbc:{sbc.end_date.isoformat()}:{sbc.accn or sbc.filed_date.isoformat()}"[:192]
            dilution_breached = yoy_share_growth is not None and yoy_share_growth >= share_growth_threshold
            metric_val = _quantize6(yoy_share_growth) if yoy_share_growth is not None else None
            thresh_val = _quantize6(share_growth_threshold) if dilution_breached else _quantize6(sbc_threshold)
            sev_level: Step1SeverityLevel = "HIGH" if dilution_breached else "MEDIUM"
            sev_score = Decimal("75.000000") if dilution_breached else Decimal("60.000000")
            ev_ref = EvidenceRef(
                raw_payload_reference=raw_payload_reference,
                payload_sha256=payload_sha256,
                source_provider="sec_edgar",
                source_record_id=src_record_id,
                source_ref=resolved_source_ref,
                filed_at_utc=anchor_pub,
                source_published_at=anchor_pub.astimezone(US_EASTERN_TZ),
                source_timezone="America/New_York",
                next_exec_session_open_utc=next_open,
                reporting_period_end=sbc.end_date,
                source_url=resolved_source_ref,
            )
            evidence = build_provenance_evidence(
                ev_ref,
                details={
                    "cik": cik10,
                    "accn": sbc.accn,
                    "form": sbc.form,
                    "filed_date": sbc.filed_date.isoformat(),
                    "reporting_period_end": sbc.end_date.isoformat(),
                    "sbc_concept": sbc.concept,
                    "sbc_usd": sbc.val,
                    "ocf_concept": ocf.concept,
                    "ocf_usd": ocf.val,
                    "ocf_status": ocf_status,
                    "numeric_anomaly": ocf_status,
                    "sbc_to_ocf": None,
                    "diluted_shares_current": diluted_cur.val if diluted_cur is not None else None,
                    "diluted_shares_prior": diluted_prev.val if diluted_prev is not None else None,
                    "yoy_diluted_share_growth": round(yoy_share_growth, 6) if yoy_share_growth is not None else None,
                    "interpretation_note": "Quantitative cash-flow and dilution signal (not fraud).",
                },
            )
            summary = format_evidence_summary(
                FLAG_US_SBC_DILUTION,
                [
                    f"Quantitative SBC/dilution anomaly ({ocf_status})",
                    f"SBC={sbc.val:,.0f} USD, OCF={ocf.val:,.0f} USD",
                    f"period_end={sbc.end_date.isoformat()}, filed={sbc.filed_date.isoformat()}",
                ],
            )
            flags.append(
                Step1ForensicFlag(
                    entity_id=entity_id,
                    filing_id=None,
                    flag_type=FLAG_US_SBC_DILUTION,
                    market="US",
                    exchange=canon_exch,
                    rule_id=active_rule.rule_id,
                    rule_version=active_rule.rule_version,
                    detector_version=active_rule.detector_version,
                    category=active_rule.category,
                    severity_score=sev_score,
                    severity_level=sev_level,
                    metric_value=metric_val,
                    threshold_value=thresh_val,
                    metric_unit=active_rule.metric_unit or "RATIO",
                    filed_at_utc=anchor_pub,
                    source_published_at=anchor_pub.astimezone(US_EASTERN_TZ),
                    source_timezone="America/New_York",
                    next_exec_session_open_utc=next_open,
                    reporting_period_end=sbc.end_date,
                    source_ref=resolved_source_ref,
                    source_record_id=src_record_id,
                    source_provider="sec_edgar",
                    payload_sha256=payload_sha256,
                    evidence=evidence,
                    evidence_summary=summary,
                    flag_status="ACTIVE",
                )
            )
            continue

        sbc_to_ocf = sbc.val / ocf.val
        sbc_breached = sbc_to_ocf >= sbc_threshold
        dilution_breached = yoy_share_growth is not None and yoy_share_growth >= share_growth_threshold

        if not sbc_breached and not dilution_breached and yoy_share_growth is None:
            missing_reason = (
                "Missing WeightedAverageNumberOfDilutedSharesOutstanding XBRL facts"
                if (not diluted_facts or diluted_cur is None)
                else "Missing prior-year diluted shares for YoY dilution growth"
            )
            flags.append(
                _build_sbc_indeterminate_flag(
                    entity_id=entity_id,
                    cik10=cik10,
                    exchange=canon_exch,
                    rule=active_rule,
                    cutoff_utc=cutoff_utc,
                    source_ref=resolved_source_ref,
                    raw_payload_reference=raw_payload_reference,
                    payload_sha256=payload_sha256,
                    reason=missing_reason,
                    missing_concepts=["WeightedAverageNumberOfDilutedSharesOutstanding"],
                    period_end=sbc.end_date,
                    accn=sbc.accn,
                    filed_at_utc=anchor_pub,
                    sbc_val=sbc.val,
                    ocf_val=ocf.val,
                    db_session=db_session,
                )
            )
            continue

        if not sbc_breached and not dilution_breached and not include_cleared:
            continue

        next_open = _safe_map_exec_open(anchor_pub, canon_exch, db_session=db_session)
        src_record_id = f"{cik10}:sbc:{sbc.end_date.isoformat()}:{sbc.accn or sbc.filed_date.isoformat()}"[:192]

        if sbc_breached and dilution_breached:
            flag_status: Step1FlagStatus = "ACTIVE"
            sev_level = "HIGH"
            sev_score = _clamp_score(Decimal("75") + Decimal(str(min(25.0, (sbc_to_ocf / sbc_threshold) * 10.0))))
            metric_val = _quantize6(sbc_to_ocf)
            thresh_val = _quantize6(sbc_threshold)
        elif sbc_breached:
            flag_status = "ACTIVE"
            sev_level = "HIGH" if sbc_to_ocf >= sbc_threshold * 2.0 else "MEDIUM"
            base = Decimal("75") if sev_level == "HIGH" else Decimal("50")
            sev_score = _clamp_score(base * Decimal(str(max(1.0, sbc_to_ocf / sbc_threshold))))
            metric_val = _quantize6(sbc_to_ocf)
            thresh_val = _quantize6(sbc_threshold)
        elif dilution_breached and yoy_share_growth is not None:
            flag_status = "ACTIVE"
            sev_level = "MEDIUM"
            sev_score = _clamp_score(Decimal("50") * Decimal(str(max(1.0, yoy_share_growth / share_growth_threshold))))
            metric_val = _quantize6(yoy_share_growth)
            thresh_val = _quantize6(share_growth_threshold)
        else:
            flag_status = "CLEARED"
            sev_level = "LOW"
            sev_score = Decimal("0.000000")
            metric_val = _quantize6(sbc_to_ocf)
            thresh_val = _quantize6(sbc_threshold)

        ev_ref = EvidenceRef(
            raw_payload_reference=raw_payload_reference,
            payload_sha256=payload_sha256,
            source_provider="sec_edgar",
            source_record_id=src_record_id,
            source_ref=resolved_source_ref,
            filed_at_utc=anchor_pub,
            source_published_at=anchor_pub.astimezone(US_EASTERN_TZ),
            source_timezone="America/New_York",
            next_exec_session_open_utc=next_open,
            reporting_period_end=sbc.end_date,
            source_url=resolved_source_ref,
        )
        evidence = build_provenance_evidence(
            ev_ref,
            details={
                "cik": cik10,
                "accn": sbc.accn,
                "form": sbc.form,
                "filed_date": sbc.filed_date.isoformat(),
                "reporting_period_end": sbc.end_date.isoformat(),
                "sbc_concept": sbc.concept,
                "sbc_usd": sbc.val,
                "ocf_concept": ocf.concept,
                "ocf_usd": ocf.val,
                "ocf_status": "POSITIVE_OCF",
                "sbc_to_ocf": round(sbc_to_ocf, 6),
                "sbc_to_ocf_threshold": sbc_threshold,
                "sbc_breached": sbc_breached,
                "diluted_shares_current": diluted_cur.val if diluted_cur is not None else None,
                "diluted_shares_prior": diluted_prev.val if diluted_prev is not None else None,
                "yoy_diluted_share_growth": round(yoy_share_growth, 6) if yoy_share_growth is not None else None,
                "yoy_diluted_share_growth_threshold": share_growth_threshold,
                "dilution_breached": dilution_breached,
                "interpretation_note": "Quantitative SBC/OCF and dilution ratio (not fraud).",
            },
        )
        growth_str = f"{yoy_share_growth:.4f}" if yoy_share_growth is not None else "N/A"
        summary = format_evidence_summary(
            FLAG_US_SBC_DILUTION,
            [
                f"SBC/OCF={sbc_to_ocf:.4f} (threshold={sbc_threshold:.2f})",
                f"YoY_diluted_growth={growth_str} (threshold={share_growth_threshold:.2f})",
                f"period_end={sbc.end_date.isoformat()}, filed={sbc.filed_date.isoformat()}",
                "quantitative dilution/cash-flow metric",
            ],
        )
        flags.append(
            Step1ForensicFlag(
                entity_id=entity_id,
                filing_id=None,
                flag_type=FLAG_US_SBC_DILUTION,
                market="US",
                exchange=canon_exch,
                rule_id=active_rule.rule_id,
                rule_version=active_rule.rule_version,
                detector_version=active_rule.detector_version,
                category=active_rule.category,
                severity_score=sev_score,
                severity_level=sev_level,
                metric_value=metric_val,
                threshold_value=thresh_val,
                metric_unit=active_rule.metric_unit or "RATIO",
                filed_at_utc=anchor_pub,
                source_published_at=anchor_pub.astimezone(US_EASTERN_TZ),
                source_timezone="America/New_York",
                next_exec_session_open_utc=next_open,
                reporting_period_end=sbc.end_date,
                source_ref=resolved_source_ref,
                source_record_id=src_record_id,
                source_provider="sec_edgar",
                payload_sha256=payload_sha256,
                evidence=evidence,
                evidence_summary=summary,
                flag_status=flag_status,
            )
        )

    if matched_periods == 0:
        return [
            _build_sbc_indeterminate_flag(
                entity_id=entity_id,
                cik10=cik10,
                exchange=canon_exch,
                rule=active_rule,
                cutoff_utc=cutoff_utc,
                source_ref=resolved_source_ref,
                raw_payload_reference=raw_payload_reference,
                payload_sha256=payload_sha256,
                reason="No period with matched SBC and Operating Cash Flow XBRL facts",
                missing_concepts=["MatchedSbcOcfPeriod"],
                db_session=db_session,
            )
        ]

    return flags


def _coerce_severity(raw_val: Any, default: Step1SeverityLevel) -> Step1SeverityLevel:
    if raw_val == "LOW":
        return "LOW"
    if raw_val == "MEDIUM":
        return "MEDIUM"
    if raw_val == "HIGH":
        return "HIGH"
    if raw_val == "CRITICAL":
        return "CRITICAL"
    return default


class UsDocumentFetcher:
    def __init__(
        self,
        *,
        user_agent: str | None = None,
        payload_store: RawPayloadStore | None = None,
        rate_limit_rps: float | None = None,
        timeout_seconds: float | None = None,
        http_client: httpx.Client | None = None,
        retry_config: RetryConfig | None = None,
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
        self._cache: dict[str, tuple[bytes, str, str]] = {}

    def _headers(self, accept: str) -> dict[str, str]:
        return {"User-Agent": self.user_agent, "Accept": accept}

    def fetch_document_bytes(
        self,
        *,
        url: str,
        category: str,
        ext: str,
        existing_ref: str | None = None,
        existing_sha256: str | None = None,
    ) -> tuple[bytes | None, str | None, str | None, str | None]:
        if url in self._cache:
            data, ref, sha = self._cache[url]
            return data, ref, sha, None

        if existing_ref and existing_sha256:
            p = Path(existing_ref)
            if p.is_file():
                data = p.read_bytes()
                if _sha256_bytes(data) == existing_sha256.strip().lower():
                    ref, sha = register_or_reference_payload(
                        self.payload_store,
                        "sec_edgar",
                        category,
                        existing_ref=existing_ref,
                        existing_sha256=existing_sha256,
                    )
                    self._cache[url] = (data, ref, sha)
                    return data, ref, sha, None

        client = self._external_client or httpx.Client(timeout=self.timeout_seconds)
        close_client = self._external_client is None
        try:
            accept = "application/xml,text/xml,*/*" if ext == "xml" else "text/html,application/xhtml+xml,*/*"
            resp, _ = request_with_retry(
                client,
                "GET",
                url,
                retry_config=self.retry_config,
                rate_limiter=self.rate_limiter,
                headers=self._headers(accept),
            )
            if resp.status_code != 200:
                return None, None, None, f"HTTP {resp.status_code} fetching {url}"
            ref, sha = register_or_reference_payload(
                self.payload_store,
                "sec_edgar",
                category,
                resp.content,
                ext=ext,
            )
            self._cache[url] = (resp.content, ref, sha)
            return resp.content, ref, sha, None
        except (httpx.HTTPError, RetryableHttpError, ValueError) as exc:
            return None, None, None, f"Request failed for {url}: {exc}"
        finally:
            if close_client:
                client.close()

    def fetch_companyfacts(
        self,
        cik10: str,
    ) -> tuple[dict[str, Any] | None, str | None, str | None, str | None]:
        url = SEC_COMPANYFACTS_URL.format(cik10=cik10)
        client = self._external_client or httpx.Client(timeout=self.timeout_seconds)
        close_client = self._external_client is None
        try:
            resp, _ = request_with_retry(
                client,
                "GET",
                url,
                retry_config=self.retry_config,
                rate_limiter=self.rate_limiter,
                headers=self._headers("application/json"),
            )
            if resp.status_code != 200:
                return None, None, None, f"SEC CompanyFacts HTTP {resp.status_code} for CIK {cik10}"
            payload = resp.json()
            if not isinstance(payload, dict):
                return None, None, None, f"SEC CompanyFacts non-object JSON for CIK {cik10}"
            encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str).encode("utf-8")
            ref, sha = register_or_reference_payload(
                self.payload_store,
                "sec_edgar",
                f"companyfacts_{cik10}",
                encoded,
                ext="json",
            )
            return payload, ref, sha, None
        except (httpx.HTTPError, RetryableHttpError, ValueError) as exc:
            return None, None, None, f"SEC CompanyFacts error for CIK {cik10}: {exc}"
        finally:
            if close_client:
                client.close()


def resolve_historical_us_entity(
    session: Session,
    entity_id: UUID,
    as_of_utc: datetime,
) -> UsEntityContext:
    cutoff = ensure_utc(as_of_utc)
    entity = session.execute(select(Entity).where(Entity.entity_id == entity_id)).scalar_one()
    idents = list(
        session.execute(
            select(SecurityIdentifier)
            .where(SecurityIdentifier.entity_id == entity_id)
            .order_by(SecurityIdentifier.valid_from.desc())
        )
        .scalars()
        .all()
    )
    active_ident: SecurityIdentifier | None = None
    for ident in idents:
        if is_valid_at(ident.valid_from, ident.valid_to, cutoff):
            active_ident = ident
            break
    if active_ident is None and idents:
        prior = [i for i in idents if ensure_utc(i.valid_from) <= cutoff]
        active_ident = prior[0] if prior else idents[-1]

    cik = (active_ident.cik if active_ident and active_ident.cik else entity.cik) or ""
    exchange = active_ident.exchange if active_ident else "XNYS"
    ticker = (active_ident.ticker if active_ident and active_ident.ticker else cik) or str(entity_id)
    return UsEntityContext(
        entity_id=entity.entity_id,
        cik=_normalize_cik10(cik) if cik else "",
        exchange=exchange,
        ticker=ticker,
        legal_name=entity.legal_name,
    )


def _filing_orm_to_record(row: Filing, *, cik: str, ticker: str | None) -> UsFilingRecord:
    return UsFilingRecord(
        entity_id=row.entity_id,
        filing_id=row.filing_id,
        cik=cik,
        exchange=row.exchange,
        ticker=ticker,
        filing_type=row.filing_type,
        accession_number=row.accession_number or row.source_record_id,
        headline=row.headline,
        reporting_period_end=row.reporting_period_end,
        source_published_at=ensure_utc(row.source_published_at),
        source_timezone=row.source_timezone,
        filed_at_utc=ensure_utc(row.published_at_utc),
        next_exec_session_open_utc=ensure_utc(row.next_exec_session_open_utc),
        source_provider=row.source_provider,
        source_record_id=row.source_record_id,
        source_url=row.source_url,
        raw_payload_reference=row.raw_payload_reference,
        payload_sha256=row.payload_sha256,
        retrieved_at_utc=ensure_utc(row.retrieved_at),
        document_metadata=dict(row.document_metadata or {}),
    )


def _ingestion_record_to_us_filing(
    rec: FilingRecord,
    *,
    cik: str,
    ticker: str | None,
    existing_filing_id: UUID | None = None,
) -> UsFilingRecord:
    return UsFilingRecord(
        entity_id=rec.entity_id,
        filing_id=existing_filing_id,
        cik=cik,
        exchange=rec.exchange,
        ticker=ticker,
        filing_type=rec.filing_type,
        accession_number=rec.accession_number or rec.source_record_id,
        headline=rec.headline,
        reporting_period_end=rec.reporting_period_end,
        source_published_at=ensure_utc(rec.source_published_at),
        source_timezone=rec.source_timezone,
        filed_at_utc=ensure_utc(rec.published_at_utc),
        next_exec_session_open_utc=ensure_utc(rec.next_exec_session_open_utc),
        source_provider=rec.source_provider,
        source_record_id=rec.source_record_id,
        source_url=rec.source_url,
        raw_payload_reference=rec.raw_payload_reference,
        payload_sha256=rec.payload_sha256,
        retrieved_at_utc=ensure_utc(rec.retrieved_at),
        document_metadata=dict(rec.document_metadata or {}),
    )


class UsForensicDetector:
    worker_name: str = "us_forensic_worker"
    market: Literal["US", "IN"] = "US"

    def __init__(
        self,
        *,
        user_agent: str | None = None,
        payload_store: RawPayloadStore | None = None,
        rate_limit_rps: float | None = None,
        timeout_seconds: float | None = None,
        http_client: httpx.Client | None = None,
        retry_config: RetryConfig | None = None,
        db_session: Session | None = None,
        include_live_feeds: bool = True,
        fetch_documents: bool = True,
        fetch_xbrl: bool = True,
        history_start_date: date = DEFAULT_US_HISTORY_START,
    ) -> None:
        settings = get_settings()
        ua = user_agent if user_agent is not None else settings.sec_user_agent
        if not ua or "@" not in ua:
            raise ValueError("SEC EDGAR requires a descriptive User-Agent containing a contact email.")
        rps = rate_limit_rps if rate_limit_rps is not None else settings.sec_rate_limit_rps
        self.payload_store = payload_store or RawPayloadStore(settings.raw_payload_dir)
        self.db_session = db_session
        self.include_live_feeds = include_live_feeds
        self.fetch_documents = fetch_documents
        self.fetch_xbrl = fetch_xbrl
        self.history_start_date = history_start_date
        self.doc_fetcher = UsDocumentFetcher(
            user_agent=ua,
            payload_store=self.payload_store,
            rate_limit_rps=min(rps, SEC_MAX_RATE_LIMIT_RPS),
            timeout_seconds=timeout_seconds,
            http_client=http_client,
            retry_config=retry_config,
        )
        self.sec_worker = SecEdgarWorker(
            user_agent=ua,
            payload_store=self.payload_store,
            rate_limit_rps=min(rps, SEC_MAX_RATE_LIMIT_RPS),
            timeout_seconds=self.doc_fetcher.timeout_seconds,
            processing_version=settings.processing_version,
            http_client=http_client,
            retry_config=self.doc_fetcher.retry_config,
            fetch_xbrl_summary=False,
            db_session=db_session,
        )

    def _load_db_filings(self, ctx: UsEntityContext, cutoff_utc: datetime) -> list[UsFilingRecord]:
        if self.db_session is None:
            return []
        rows = (
            self.db_session.execute(
                select(Filing)
                .where(
                    and_(
                        Filing.entity_id == ctx.entity_id,
                        Filing.market == "US",
                        Filing.published_at_utc <= cutoff_utc,
                    )
                )
                .order_by(Filing.published_at_utc.asc(), Filing.source_record_id.asc())
            )
            .scalars()
            .all()
        )
        return [_filing_orm_to_record(r, cik=ctx.cik, ticker=ctx.ticker) for r in rows]

    def detect_for_entity(
        self,
        ctx: UsEntityContext,
        *,
        as_of_utc: datetime,
        rules: Sequence[RuleConfigRecord] | Mapping[str, RuleConfigRecord] | None = None,
        filings_override: Sequence[UsFilingRecord] | None = None,
        companyfacts_override: Mapping[str, Any] | None = None,
        companyfacts_ref: str | None = None,
        companyfacts_sha256: str | None = None,
        html_documents: Mapping[str, str | bytes] | None = None,
        xml_documents: Mapping[str, bytes | str] | None = None,
        include_cleared_sbc: bool = True,
    ) -> tuple[list[Step1ForensicFlag], list[dict[str, Any]]]:
        cutoff_utc = ensure_utc(as_of_utc)
        diagnostics: list[dict[str, Any]] = []
        merged_by_key: dict[tuple[str, str], UsFilingRecord] = {}

        if filings_override is not None:
            for rec in filings_override:
                if ensure_utc(rec.filed_at_utc) <= cutoff_utc:
                    merged_by_key[(rec.source_provider, rec.source_record_id)] = rec
        else:
            for rec in self._load_db_filings(ctx, cutoff_utc):
                merged_by_key[(rec.source_provider, rec.source_record_id)] = rec

            if self.include_live_feeds and ctx.cik:
                cal_first_date, _ = ExchangeCalendarService().get_calendar_bounds(normalize_exchange(ctx.exchange))
                start_d = max(self.history_start_date, cal_first_date)
                end_d = min(cutoff_utc.date(), date(2027, 12, 30))
                if end_d >= start_d:
                    target = EntityTarget(
                        entity_id=ctx.entity_id,
                        market="US",
                        exchange=ctx.exchange,
                        ticker=ctx.ticker,
                        cik=ctx.cik,
                        currency="USD",
                        entity_type="EQUITY",
                        status="ACTIVE",
                    )
                    live_res = self.sec_worker.fetch_filings(
                        target=target,
                        start_date=start_d,
                        end_date=end_d,
                        target_forms=set(STEP1_US_FORMS),
                    )
                    if live_res.issues:
                        diagnostics.append(
                            {"entity_id": str(ctx.entity_id), "ticker": ctx.ticker, "issues": list(live_res.issues)}
                        )
                    for live_rec in live_res.filings:
                        if not isinstance(live_rec, FilingRecord):
                            continue
                        if ensure_utc(live_rec.published_at_utc) > cutoff_utc:
                            continue
                        key = (live_rec.source_provider, live_rec.source_record_id)
                        existing = merged_by_key.get(key)
                        if existing is None:
                            merged_by_key[key] = _ingestion_record_to_us_filing(
                                live_rec, cik=ctx.cik, ticker=ctx.ticker
                            )
                        elif not existing.document_metadata and live_rec.document_metadata:
                            merged_by_key[key] = _ingestion_record_to_us_filing(
                                live_rec, cik=ctx.cik, ticker=ctx.ticker, existing_filing_id=existing.filing_id
                            )

        all_filings = sorted(
            merged_by_key.values(),
            key=lambda f: (ensure_utc(f.filed_at_utc), f.accession_number),
        )
        active_fetcher = self.doc_fetcher if self.fetch_documents else None

        flags: list[Step1ForensicFlag] = []
        flags.extend(
            detect_us_auditor_resignation(
                all_filings,
                as_of_utc=cutoff_utc,
                rules=rules,
                html_documents=html_documents,
                doc_fetcher=active_fetcher,
                db_session=self.db_session,
            )
        )
        flags.extend(
            detect_us_accounting_restatement(
                all_filings,
                as_of_utc=cutoff_utc,
                rules=rules,
                html_documents=html_documents,
                doc_fetcher=active_fetcher,
                db_session=self.db_session,
            )
        )
        flags.extend(
            detect_us_form4_cluster_selling(
                all_filings,
                as_of_utc=cutoff_utc,
                rules=rules,
                xml_documents=xml_documents,
                doc_fetcher=active_fetcher,
                db_session=self.db_session,
                fetch_all_when_large=xml_documents is not None,
            )
        )

        if self.fetch_xbrl:
            sbc_rule = _resolve_rule(FLAG_US_SBC_DILUTION, as_of_utc=cutoff_utc, rules=rules)
            if not ctx.cik:
                reason = f"Missing SEC CIK for US entity {ctx.ticker}"
                err_bytes = reason.encode("utf-8")
                err_ref, err_sha = register_or_reference_payload(
                    self.payload_store,
                    "sec_edgar",
                    "companyfacts_missing_cik",
                    err_bytes,
                    ext="txt",
                )
                flags.append(
                    _build_sbc_indeterminate_flag(
                        entity_id=ctx.entity_id,
                        cik10="0000000000",
                        exchange=normalize_exchange(ctx.exchange),
                        rule=sbc_rule,
                        cutoff_utc=cutoff_utc,
                        source_ref=f"sec_edgar://companyfacts/missing_cik/{ctx.entity_id}",
                        raw_payload_reference=err_ref,
                        payload_sha256=err_sha,
                        reason=reason,
                        missing_concepts=["CIK"],
                        db_session=self.db_session,
                    )
                )
            else:
                cik10 = _normalize_cik10(ctx.cik)
                accn_map = {
                    f.accession_number: ensure_utc(f.filed_at_utc)
                    for f in all_filings
                    if f.accession_number
                }
                cf_payload: Mapping[str, Any] | None = companyfacts_override
                cf_ref = companyfacts_ref
                cf_sha = companyfacts_sha256
                cf_err: str | None = None

                if cf_payload is None and self.include_live_feeds:
                    cf_payload, cf_ref, cf_sha, cf_err = self.doc_fetcher.fetch_companyfacts(cik10)

                if cf_payload is not None:
                    if not cf_ref or not cf_sha:
                        encoded = json.dumps(cf_payload, sort_keys=True, separators=(",", ":"), default=str).encode(
                            "utf-8"
                        )
                        cf_ref, cf_sha = register_or_reference_payload(
                            self.payload_store,
                            "sec_edgar",
                            f"companyfacts_{cik10}",
                            encoded,
                            ext="json",
                        )
                    flags.extend(
                        detect_us_sbc_dilution(
                            entity_id=ctx.entity_id,
                            cik=cik10,
                            exchange=ctx.exchange,
                            companyfacts_payload=cf_payload,
                            as_of_utc=cutoff_utc,
                            raw_payload_reference=cf_ref,
                            payload_sha256=cf_sha,
                            rule=sbc_rule,
                            accn_published_map=accn_map,
                            db_session=self.db_session,
                            include_cleared=include_cleared_sbc,
                        )
                    )
                elif cf_err:
                    diagnostics.append({"entity_id": str(ctx.entity_id), "ticker": ctx.ticker, "xbrl_error": cf_err})
                    err_ref, err_sha = register_or_reference_payload(
                        self.payload_store,
                        "sec_edgar",
                        f"companyfacts_error_{cik10}",
                        cf_err.encode("utf-8"),
                        ext="txt",
                    )
                    flags.append(
                        _build_sbc_indeterminate_flag(
                            entity_id=ctx.entity_id,
                            cik10=cik10,
                            exchange=normalize_exchange(ctx.exchange),
                            rule=sbc_rule,
                            cutoff_utc=cutoff_utc,
                            source_ref=SEC_COMPANYFACTS_URL.format(cik10=cik10),
                            raw_payload_reference=err_ref,
                            payload_sha256=err_sha,
                            reason=cf_err,
                            missing_concepts=["CompanyFacts"],
                            db_session=self.db_session,
                        )
                    )

        dedup: dict[tuple[UUID, str, str, str, str], Step1ForensicFlag] = {}
        for flag in flags:
            dedup_key = (
                flag.entity_id,
                flag.flag_type,
                flag.rule_version,
                flag.source_provider,
                flag.source_record_id,
            )
            dedup[dedup_key] = flag

        return list(dedup.values()), diagnostics


def _load_us_entity_contexts(session: Session, as_of_utc: datetime) -> list[UsEntityContext]:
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
            .where(and_(Entity.entity_id.in_(subq), Entity.primary_country == "US", Entity.entity_type == "EQUITY"))
            .order_by(Entity.source_record_id.asc())
        )
        .scalars()
        .all()
    )
    if not entities:
        entities = list(
            session.execute(
                select(Entity)
                .where(and_(Entity.primary_country == "US", Entity.entity_type == "EQUITY"))
                .order_by(Entity.source_record_id.asc())
            )
            .scalars()
            .all()
        )
    return [resolve_historical_us_entity(session, ent.entity_id, as_of_utc) for ent in entities]


def run_us_step1_detection(
    session: Session,
    *,
    as_of_utc: datetime | None = None,
    rules: Sequence[RuleConfigRecord] | Mapping[str, RuleConfigRecord] | None = None,
    payload_store: RawPayloadStore | None = None,
    include_live_feeds: bool = False,
    fetch_documents: bool = False,
    fetch_xbrl: bool = False,
    http_client: httpx.Client | None = None,
    include_cleared_sbc: bool = True,
) -> Step1DetectorReport:
    cutoff_utc = ensure_utc(as_of_utc) if as_of_utc is not None else datetime.now(UTC)
    contexts = _load_us_entity_contexts(session, cutoff_utc)
    detector = UsForensicDetector(
        payload_store=payload_store,
        http_client=http_client,
        db_session=session,
        include_live_feeds=include_live_feeds,
        fetch_documents=fetch_documents,
        fetch_xbrl=fetch_xbrl,
    )

    all_flags: dict[tuple[UUID, str, str, str, str], Step1ForensicFlag] = {}
    all_diagnostics: list[dict[str, Any]] = []
    for ctx in contexts:
        entity_flags, diags = detector.detect_for_entity(
            ctx,
            as_of_utc=cutoff_utc,
            rules=rules,
            include_cleared_sbc=include_cleared_sbc,
        )
        all_diagnostics.extend(diags)
        for flag in entity_flags:
            key = (
                flag.entity_id,
                flag.flag_type,
                flag.rule_version,
                flag.source_provider,
                flag.source_record_id,
            )
            all_flags[key] = flag

    return Step1DetectorReport(
        worker_name=detector.worker_name,
        market="US",
        entities_evaluated=len(contexts),
        flags=list(all_flags.values()),
        diagnostics=all_diagnostics,
    )
