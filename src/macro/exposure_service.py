import hashlib
import re
import xml.etree.ElementTree as ET
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, Literal
from uuid import UUID, uuid4

import httpx
from bs4 import BeautifulSoup
from pydantic import BaseModel, ConfigDict, model_validator
from sqlalchemy import and_, select
from sqlalchemy.orm import Session

from macro.factor_registry import sync_macro_factor_registry
from pit_research.config import get_settings
from pit_research.db.models import Entity, EntityMacroExposure, Filing, SecurityIdentifier
from pit_research.db.temporal import OPEN_ENDED_VALID_TO, ensure_utc
from pit_research.ingestion.base import RawPayloadStore
from pit_research.ingestion.retry import RetryConfig, request_with_retry

STEP2_HYPOTHESIS_RULE_VERSION = "step2_hyp_v1.0.0"

ExposureCategory = Literal[
    "REVENUE",
    "COST",
    "CURRENCY",
    "INTEREST_RATE",
    "COMMODITY",
    "POLICY",
    "GEOGRAPHY",
    "MARKET_BETA",
]

_DEC_NUM_RE = re.compile(r"[-+]?\d[\d,]*(?:\.\d+)?")
_US_REGION_RE = re.compile(
    r"(?<!\w)(?:united\s+states|u\.s\.a?\.?|north\s+america|americas)(?!\w)",
    re.IGNORECASE,
)
_IN_REGION_RE = re.compile(r"(?<!\w)india(?!\w)", re.IGNORECASE)
_CURR_RE = re.compile(r"\b(USD|INR|EUR|GBP|JPY)\b", re.IGNORECASE)
_UNITS_MILLIONS_RE = re.compile(r"in\s+millions", re.IGNORECASE)
_UNITS_CROES_RE = re.compile(r"in\s+crores?", re.IGNORECASE)
_UNITS_LAKHS_RE = re.compile(r"in\s+lakhs?", re.IGNORECASE)


class ExposureHypothesisCandidate(BaseModel):
    model_config = ConfigDict(frozen=True)

    entity_id: UUID
    factor_code: str
    exposure_category: ExposureCategory
    valid_from: datetime
    valid_to: datetime = OPEN_ENDED_VALID_TO
    expected_sign: int
    revenue_share_pct: Decimal | None = None
    exposure_weight: Decimal | None = None
    reported_currency: str | None = None
    reporting_period: str | None = None
    normalization_method: str | None = None
    hypothesis_description: str
    evidence_source_ref: str
    evidence_published_at_utc: datetime
    hypothesis_status: str = "PENDING"
    rule_version: str = STEP2_HYPOTHESIS_RULE_VERSION

    @model_validator(mode="after")
    def _validate_bounds(self) -> "ExposureHypothesisCandidate":
        vf = ensure_utc(self.valid_from)
        vt = ensure_utc(self.valid_to)
        ev_pub = ensure_utc(self.evidence_published_at_utc)
        if vt <= vf:
            raise ValueError("ExposureHypothesisCandidate valid_to must strictly exceed valid_from.")
        if self.expected_sign not in (-1, 0, 1):
            raise ValueError("expected_sign must be -1, 0, or 1.")
        if self.revenue_share_pct is not None and (
            self.revenue_share_pct < Decimal("0") or self.revenue_share_pct > Decimal("100")
        ):
            raise ValueError("revenue_share_pct must be between 0 and 100.")
        object.__setattr__(self, "valid_from", vf)
        object.__setattr__(self, "valid_to", vt)
        object.__setattr__(self, "evidence_published_at_utc", ev_pub)
        return self


class GeographicRevenueObservation(BaseModel):
    model_config = ConfigDict(frozen=True)

    region_label: str
    revenue_amount: Decimal | None = None
    total_revenue_amount: Decimal | None = None
    revenue_share_pct: Decimal
    reported_currency: str
    reporting_period: str
    normalization_method: str
    source_ref: str
    published_at_utc: datetime


def _parse_first_decimal(cell_text: str) -> Decimal | None:
    cleaned = cell_text.replace("$", "").replace("%", "").strip()
    m = _DEC_NUM_RE.search(cleaned)
    if m is None:
        return None
    raw = m.group(0).replace(",", "")
    try:
        return Decimal(raw)
    except Exception:
        return None


def _q4(val: Decimal) -> Decimal:
    return val.quantize(Decimal("0.0001"))


def _q6(val: Decimal) -> Decimal:
    return val.quantize(Decimal("0.000001"))


def select_geography_report_filename(filing_summary_xml: str) -> tuple[str | None, str | None]:
    try:
        root = ET.fromstring(filing_summary_xml)
    except ET.ParseError:
        return None, None
    ranked: list[tuple[int, str, str]] = []
    for rep in root.iter("Report"):
        short_name = (rep.findtext("ShortName") or "").strip()
        html_file = (rep.findtext("HtmlFileName") or "").strip()
        if not short_name or not html_file.lower().endswith(".htm"):
            continue
        low = short_name.lower()
        score = 0
        if "countries" in low or "geograph" in low:
            score += 4
        if "disaggregated" in low or "revenue" in low or "net sales" in low:
            score += 3
        if "details" in low:
            score += 2
        if "parenthetical" in low or "long-lived assets" in low or "goodwill" in low:
            score -= 5
        if score >= 3:
            ranked.append((score, html_file, short_name))
    if not ranked:
        return None, None
    ranked.sort(key=lambda item: (-item[0], item[1]))
    _, best_file, best_name = ranked[0]
    return best_file, best_name


def parse_sec_geography_report_html(
    report_html: str,
    *,
    source_ref: str,
    published_at_utc: datetime,
    target_region: Literal["US", "IN"] = "US",
) -> GeographicRevenueObservation | None:
    soup = BeautifulSoup(report_html, "html.parser")
    rows = soup.find_all("tr")
    if not rows:
        return None

    full_header_text = " ".join(r.get_text(" ", strip=True) for r in rows[:3])
    curr_match = _CURR_RE.search(full_header_text)
    currency = curr_match.group(1).upper() if curr_match else "USD"
    norm_method = "SEC_XBRL_HTML_REPORT_RATIO"
    if _UNITS_MILLIONS_RE.search(full_header_text):
        norm_method = "MILLIONS_TO_RATIO_PCT"
    elif _UNITS_CROES_RE.search(full_header_text):
        norm_method = "CRORES_TO_RATIO_PCT"
    elif _UNITS_LAKHS_RE.search(full_header_text):
        norm_method = "LAKHS_TO_RATIO_PCT"

    reporting_period = "LATEST_REPORTED_PERIOD"
    for tr in rows[:4]:
        cells = [c.get_text(" ", strip=True) for c in tr.find_all(["th", "td"]) if c.get_text(" ", strip=True)]
        months = (
            "Jan.",
            "Feb.",
            "Mar.",
            "Apr.",
            "May",
            "Jun.",
            "Jul.",
            "Aug.",
            "Sep.",
            "Oct.",
            "Nov.",
            "Dec.",
            "March 31",
            "December 31",
        )
        for cell in cells:
            if any(m in cell for m in months):
                reporting_period = cell[:32]
                break
        if reporting_period != "LATEST_REPORTED_PERIOD":
            break

    is_pct_table = "%" in full_header_text or "percentage" in full_header_text.lower()
    region_pattern = _US_REGION_RE if target_region == "US" else _IN_REGION_RE

    total_rev: Decimal | None = None
    region_val: Decimal | None = None
    matched_label = ""
    active_section_label = ""

    for tr in rows:
        cells = [c.get_text(" ", strip=True) for c in tr.find_all(["th", "td"])]
        non_empty = [c for c in cells if c]
        if not non_empty:
            continue
        label = non_empty[0]
        stop_labels = ("x", "name:", "namespace prefix:", "data type:", "balance type:", "period type:")
        if label.lower() in stop_labels or label.startswith("- "):
            break
        numeric_cells = [_parse_first_decimal(c) for c in non_empty[1:]]
        numeric_vals = [v for v in numeric_cells if v is not None]

        if not numeric_vals:
            low_raw = label.lower()
            if "[line items]" in low_raw:
                continue
            is_table_header = bool(tr.find("th")) or any(
                hdr in low_raw for hdr in ("in millions", "in thousands", "months ended", "disaggregated")
            )
            if not is_table_header and len(label) < 80:
                active_section_label = label
            continue

        row_val = numeric_vals[0]
        low_label = label.lower()
        low_sec = active_section_label.lower()

        if region_pattern.search(label):
            if region_val is None:
                region_val = row_val
                matched_label = label
        elif region_pattern.search(low_sec) and any(
            k in low_label for k in ("net sales", "revenue", "sales", "total")
        ):
            if region_val is None:
                region_val = row_val
                matched_label = active_section_label
        elif (
            total_rev is None
            and not region_pattern.search(low_sec)
            and any(
                k in low_label
                for k in (
                    "total net sales",
                    "total revenue",
                    "total revenues",
                    "net sales",
                    "sales to customers",
                    "revenue from operations",
                    "revenues",
                )
            )
            and "deferred" not in low_label
        ):
            total_rev = row_val

    if region_val is None:
        return None

    if is_pct_table and Decimal("0") <= region_val <= Decimal("100"):
        return GeographicRevenueObservation(
            region_label=matched_label[:64],
            revenue_amount=None,
            total_revenue_amount=None,
            revenue_share_pct=_q4(region_val),
            reported_currency=currency,
            reporting_period=reporting_period,
            normalization_method="DIRECT_DISCLOSED_PCT",
            source_ref=source_ref[:512],
            published_at_utc=ensure_utc(published_at_utc),
        )

    if total_rev is None or total_rev <= 0 or region_val < 0 or region_val > total_rev * Decimal("1.05"):
        return None

    pct = min(Decimal("100.0000"), _q4((region_val / total_rev) * Decimal("100")))
    return GeographicRevenueObservation(
        region_label=matched_label[:64],
        revenue_amount=region_val,
        total_revenue_amount=total_rev,
        revenue_share_pct=pct,
        reported_currency=currency,
        reporting_period=reporting_period,
        normalization_method=norm_method,
        source_ref=source_ref[:512],
        published_at_utc=ensure_utc(published_at_utc),
    )


def _save_sec_doc_bytes(store: RawPayloadStore, subdir: str, content: bytes, ext: str) -> tuple[str, str]:
    sha = hashlib.sha256(content).hexdigest()
    out_dir = store.base_dir / "sec_edgar" / subdir / datetime.now(UTC).strftime("%Y-%m-%d")
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"{sha}.{ext}"
    if not path.exists():
        path.write_bytes(content)
    return str(path), sha


def fetch_sec_geography_for_cik(
    cik: str,
    *,
    payload_store: RawPayloadStore | None = None,
    http_client: httpx.Client | None = None,
    target_region: Literal["US", "IN"] = "US",
    max_filings: int = 2,
) -> list[GeographicRevenueObservation]:
    settings = get_settings()
    store = payload_store or RawPayloadStore(settings.raw_payload_dir)
    cik10 = cik.strip().zfill(10)
    cik_int = str(int(cik10))
    headers = {"User-Agent": settings.sec_user_agent, "Accept-Encoding": "gzip, deflate"}
    own_client = http_client is None
    client = http_client or httpx.Client(headers=headers, timeout=20.0)
    observations: list[GeographicRevenueObservation] = []
    try:
        sub_url = f"https://data.sec.gov/submissions/CIK{cik10}.json"
        sub_resp, _ = request_with_retry(client, "GET", sub_url, retry_config=RetryConfig(max_attempts=2))
        if sub_resp.status_code != 200:
            return []
        _save_sec_doc_bytes(store, f"geo_sub_{cik10}", sub_resp.content, "json")
        sub_data = sub_resp.json()
        recent = sub_data.get("filings", {}).get("recent", {})
        forms = recent.get("form", [])
        accs = recent.get("accessionNumber", [])
        dts = recent.get("acceptanceDateTime", [])

        annual_candidates = [
            (f, acc, dt)
            for f, acc, dt in zip(forms, accs, dts, strict=False)
            if f in ("10-K", "20-F") and acc and dt
        ][:max_filings]

        for form_type, acc, raw_dt in annual_candidates:
            pub_utc = datetime.fromisoformat(raw_dt.replace("Z", "+00:00")).astimezone(UTC)
            acc_nodash = acc.replace("-", "")
            summary_url = f"https://www.sec.gov/Archives/edgar/data/{cik_int}/{acc_nodash}/FilingSummary.xml"
            sum_resp, _ = request_with_retry(client, "GET", summary_url, retry_config=RetryConfig(max_attempts=2))
            if sum_resp.status_code != 200:
                continue
            rep_file, _ = select_geography_report_filename(sum_resp.text)
            if rep_file is None:
                continue
            rep_url = f"https://www.sec.gov/Archives/edgar/data/{cik_int}/{acc_nodash}/{rep_file}"
            rep_resp, _ = request_with_retry(client, "GET", rep_url, retry_config=RetryConfig(max_attempts=2))
            if rep_resp.status_code != 200:
                continue
            raw_ref, _ = _save_sec_doc_bytes(store, f"geo_rep_{cik10}", rep_resp.content, "htm")
            parsed = parse_sec_geography_report_html(
                rep_resp.text,
                source_ref=f"{rep_url} ({form_type} {acc}) [{raw_ref}]",
                published_at_utc=pub_utc,
                target_region=target_region,
            )
            if parsed is not None:
                observations.append(parsed)
    except Exception:
        return observations
    finally:
        if own_client:
            client.close()
    return observations


def upsert_exposure_hypothesis(
    session: Session,
    candidate: ExposureHypothesisCandidate,
) -> UUID:
    existing = list(
        session.execute(
            select(EntityMacroExposure)
            .where(
                and_(
                    EntityMacroExposure.entity_id == candidate.entity_id,
                    EntityMacroExposure.factor_code == candidate.factor_code,
                )
            )
            .order_by(EntityMacroExposure.valid_from.asc())
        )
        .scalars()
        .all()
    )

    new_vf = ensure_utc(candidate.valid_from)
    next_rows = [row for row in existing if ensure_utc(row.valid_from) > new_vf]
    upper_bound = ensure_utc(next_rows[0].valid_from) if next_rows else OPEN_ENDED_VALID_TO
    new_vt = min(ensure_utc(candidate.valid_to), upper_bound)

    for row in existing:
        row_vf = ensure_utc(row.valid_from)
        row_vt = ensure_utc(row.valid_to)
        if row_vf == new_vf:
            row.valid_to = new_vt
            row.exposure_category = candidate.exposure_category
            row.expected_sign = candidate.expected_sign
            row.revenue_share_pct = candidate.revenue_share_pct
            row.exposure_weight = candidate.exposure_weight
            row.reported_currency = candidate.reported_currency
            row.reporting_period = candidate.reporting_period
            row.normalization_method = candidate.normalization_method
            row.hypothesis_description = candidate.hypothesis_description
            row.evidence_source_ref = candidate.evidence_source_ref[:512]
            row.evidence_published_at_utc = ensure_utc(candidate.evidence_published_at_utc)
            if candidate.hypothesis_status != "PENDING" or row.hypothesis_status in (None, "PENDING"):
                row.hypothesis_status = candidate.hypothesis_status
            row.rule_version = candidate.rule_version
            session.flush()
            return row.exposure_id
        if row_vf < new_vf < row_vt:
            row.valid_to = new_vf
            session.flush()

    exp_id = uuid4()
    session.add(
        EntityMacroExposure(
            exposure_id=exp_id,
            entity_id=candidate.entity_id,
            factor_code=candidate.factor_code,
            exposure_category=candidate.exposure_category,
            valid_from=new_vf,
            valid_to=new_vt,
            expected_sign=candidate.expected_sign,
            revenue_share_pct=candidate.revenue_share_pct,
            exposure_weight=candidate.exposure_weight,
            reported_currency=candidate.reported_currency,
            reporting_period=candidate.reporting_period,
            normalization_method=candidate.normalization_method,
            hypothesis_description=candidate.hypothesis_description,
            evidence_source_ref=candidate.evidence_source_ref[:512],
            evidence_published_at_utc=ensure_utc(candidate.evidence_published_at_utc),
            hypothesis_status=candidate.hypothesis_status,
            rule_version=candidate.rule_version,
        )
    )
    session.flush()
    return exp_id


def query_exposures_as_of(
    session: Session,
    *,
    as_of_utc: datetime,
    entity_id: UUID | None = None,
    factor_code: str | None = None,
) -> list[EntityMacroExposure]:
    cutoff = ensure_utc(as_of_utc)
    conds = [
        EntityMacroExposure.valid_from <= cutoff,
        EntityMacroExposure.valid_to > cutoff,
        EntityMacroExposure.evidence_published_at_utc <= cutoff,
    ]
    if entity_id is not None:
        conds.append(EntityMacroExposure.entity_id == entity_id)
    if factor_code is not None:
        conds.append(EntityMacroExposure.factor_code == factor_code)
    return list(
        session.execute(
            select(EntityMacroExposure)
            .where(and_(*conds))
            .order_by(EntityMacroExposure.entity_id.asc(), EntityMacroExposure.factor_code.asc())
        )
        .scalars()
        .all()
    )


def _match_filing_keyword_hypothesis(
    entity: Entity,
    ticker: str,
    filing: Filing,
) -> list[ExposureHypothesisCandidate]:
    text_blob = f"{filing.filing_type} {filing.headline or ''}".lower()
    pub_utc = ensure_utc(filing.published_at_utc)
    exec_utc = ensure_utc(filing.next_exec_session_open_utc)
    source_ref = (
        f"{filing.source_provider}:{filing.source_record_id} ({filing.source_url or filing.raw_payload_reference})"
    )
    results: list[ExposureHypothesisCandidate] = []

    if (
        "tariff" in text_blob
        or "usfda" in text_blob
        or "fda" in text_blob
        or (
            "pharma" in (entity.sector or "").lower()
            and any(k in text_blob for k in ("us", "export", "import alert", "customs"))
        )
    ):
        results.append(
            ExposureHypothesisCandidate(
                entity_id=entity.entity_id,
                factor_code="US_PHARMA_TARIFF_POLICY",
                exposure_category="POLICY",
                valid_from=exec_utc,
                expected_sign=-1,
                revenue_share_pct=None,
                reported_currency="INR" if entity.primary_country == "IN" else "USD",
                reporting_period=str(filing.reporting_period_end) if filing.reporting_period_end else None,
                normalization_method="DISCLOSURE_QUALITATIVE_NO_PCT_INFERRED",
                hypothesis_description=(
                    f"{ticker} disclosure-anchored US tariff/FDA regulatory policy exposure ({filing.filing_type})."
                ),
                evidence_source_ref=source_ref[:512],
                evidence_published_at_utc=pub_utc,
                hypothesis_status="PENDING",
            )
        )

    brent_keywords = (
        "crude",
        "brent",
        "petroleum",
        "refinery",
        "onshore",
        "offshore",
        "oil and gas",
        "aviation turbine fuel",
        "atf",
    )
    if any(k in text_blob for k in brent_keywords):
        producer_keywords = ("upstream", "exploration", "production", "crude oil price", "offshore", "ongc", "exxon")
        is_producer = any(k in text_blob for k in producer_keywords) or ticker in ("ONGC", "XOM")
        exp_cat: ExposureCategory = "REVENUE" if is_producer else "COST"
        sign = 1 if is_producer else -1
        results.append(
            ExposureHypothesisCandidate(
                entity_id=entity.entity_id,
                factor_code="BRENT_CRUDE",
                exposure_category=exp_cat,
                valid_from=exec_utc,
                expected_sign=sign,
                revenue_share_pct=None,
                reported_currency="INR" if entity.primary_country == "IN" else "USD",
                reporting_period=str(filing.reporting_period_end) if filing.reporting_period_end else None,
                normalization_method="DISCLOSURE_QUALITATIVE_NO_PCT_INFERRED",
                hypothesis_description=(
                    f"{ticker} {exp_cat.lower()} sensitivity to Brent crude prices anchored on "
                    f"filing {filing.source_record_id}."
                ),
                evidence_source_ref=source_ref[:512],
                evidence_published_at_utc=pub_utc,
                hypothesis_status="PENDING",
            )
        )

    fx_keywords = ("usd/inr", "foreign exchange", "forex", "export revenue", "dollar revenue", "exchange rate")
    if any(k in text_blob for k in fx_keywords):
        exporter_keywords = ("export revenue", "software", "it services", "pharma", "dollar revenue")
        is_exporter = any(k in text_blob for k in exporter_keywords)
        exp_cat = "REVENUE" if is_exporter else "COST"
        sign = 1 if is_exporter else -1
        results.append(
            ExposureHypothesisCandidate(
                entity_id=entity.entity_id,
                factor_code="USD_INR",
                exposure_category=exp_cat,
                valid_from=exec_utc,
                expected_sign=sign,
                revenue_share_pct=None,
                reported_currency="INR" if entity.primary_country == "IN" else "USD",
                reporting_period=str(filing.reporting_period_end) if filing.reporting_period_end else None,
                normalization_method="DISCLOSURE_QUALITATIVE_NO_PCT_INFERRED",
                hypothesis_description=(
                    f"{ticker} USD/INR {exp_cat.lower()} exposure disclosed in {filing.filing_type}."
                ),
                evidence_source_ref=source_ref[:512],
                evidence_published_at_utc=pub_utc,
                hypothesis_status="PENDING",
            )
        )

    raw_mat_keywords = ("raw material", "steel price", "copper", "aluminium", "input cost", "commodity price")
    if any(k in text_blob for k in raw_mat_keywords):
        results.append(
            ExposureHypothesisCandidate(
                entity_id=entity.entity_id,
                factor_code="COPPER_HG",
                exposure_category="COST",
                valid_from=exec_utc,
                expected_sign=-1,
                revenue_share_pct=None,
                reported_currency="INR" if entity.primary_country == "IN" else "USD",
                reporting_period=str(filing.reporting_period_end) if filing.reporting_period_end else None,
                normalization_method="DISCLOSURE_QUALITATIVE_NO_PCT_INFERRED",
                hypothesis_description=(
                    f"{ticker} raw-material input cost sensitivity disclosed in {filing.filing_type}."
                ),
                evidence_source_ref=source_ref[:512],
                evidence_published_at_utc=pub_utc,
                hypothesis_status="PENDING",
            )
        )

    rate_keywords = (
        "net interest income",
        "net interest margin",
        "repo rate",
        "rbi policy",
        "interest rate sensitivity",
        "treasury yield",
        "cost of funds",
    )
    if any(k in text_blob for k in rate_keywords):
        factor = "INDIA_POLICY_RATE" if entity.primary_country == "IN" else "US_10Y_YIELD"
        is_reit_or_util = any(k in (entity.sector or "").lower() for k in ("real estate", "utilities", "power"))
        results.append(
            ExposureHypothesisCandidate(
                entity_id=entity.entity_id,
                factor_code=factor,
                exposure_category="INTEREST_RATE",
                valid_from=exec_utc,
                expected_sign=-1 if is_reit_or_util else 1,
                revenue_share_pct=None,
                reported_currency="INR" if entity.primary_country == "IN" else "USD",
                reporting_period=str(filing.reporting_period_end) if filing.reporting_period_end else None,
                normalization_method="DISCLOSURE_QUALITATIVE_NO_PCT_INFERRED",
                hypothesis_description=f"{ticker} interest-rate sensitivity documented in {filing.filing_type}.",
                evidence_source_ref=source_ref[:512],
                evidence_published_at_utc=pub_utc,
                hypothesis_status="PENDING",
            )
        )

    return results


def build_and_persist_disclosure_hypotheses(
    session: Session,
    *,
    include_sec_geography: bool = True,
    max_sec_entities: int = 24,
) -> dict[str, Any]:
    sync_macro_factor_registry(session)

    entities = list(
        session.execute(select(Entity).where(Entity.entity_type == "EQUITY").order_by(Entity.legal_name.asc()))
        .scalars()
        .all()
    )
    idents = list(session.execute(select(SecurityIdentifier)).scalars().all())
    ident_by_ent: dict[UUID, list[SecurityIdentifier]] = {}
    for ident in idents:
        ident_by_ent.setdefault(ident.entity_id, []).append(ident)

    all_filings = list(
        session.execute(select(Filing).order_by(Filing.published_at_utc.asc()))
        .scalars()
        .all()
    )
    filings_by_ent: dict[UUID, list[Filing]] = {}
    for f in all_filings:
        filings_by_ent.setdefault(f.entity_id, []).append(f)

    candidates: dict[tuple[UUID, str, datetime], ExposureHypothesisCandidate] = {}

    sec_checked = 0
    geo_extracted = 0
    for ent in entities:
        ent_idents = ident_by_ent.get(ent.entity_id, [])
        primary_tkr = next((i.ticker for i in ent_idents if i.ticker), ent.legal_name[:12])
        ent_filings = filings_by_ent.get(ent.entity_id, [])

        if ent_filings:
            first_f = ent_filings[0]
            mkt_factor = "SP500_INDEX" if ent.primary_country == "US" else "NIFTY50_INDEX"
            anchor = ensure_utc(first_f.next_exec_session_open_utc)
            candidates[(ent.entity_id, mkt_factor, anchor)] = ExposureHypothesisCandidate(
                entity_id=ent.entity_id,
                factor_code=mkt_factor,
                exposure_category="MARKET_BETA",
                valid_from=anchor,
                expected_sign=1,
                revenue_share_pct=None,
                exposure_weight=Decimal("1.000000"),
                reported_currency="USD" if ent.primary_country == "US" else "INR",
                reporting_period=None,
                normalization_method="PRIMARY_LISTING_BENCHMARK",
                hypothesis_description=(
                    f"{primary_tkr} primary market index exposure anchored on "
                    f"first ingested filing {first_f.source_record_id}."
                ),
                evidence_source_ref=f"{first_f.source_provider}:{first_f.source_record_id}",
                evidence_published_at_utc=ensure_utc(first_f.published_at_utc),
                hypothesis_status="PENDING",
            )

        for fl in ent_filings:
            for cand in _match_filing_keyword_hypothesis(ent, primary_tkr, fl):
                key = (cand.entity_id, cand.factor_code, cand.valid_from)
                candidates[key] = cand

        if include_sec_geography and ent.cik and sec_checked < max_sec_entities:
            sec_checked += 1
            geos = fetch_sec_geography_for_cik(ent.cik, target_region="US", max_filings=1)
            for geo in geos:
                geo_extracted += 1
                exec_anchor = ensure_utc(geo.published_at_utc) + timedelta(minutes=1)
                candidates[(ent.entity_id, "US_REVENUE_GEO_SHARE", exec_anchor)] = ExposureHypothesisCandidate(
                    entity_id=ent.entity_id,
                    factor_code="US_REVENUE_GEO_SHARE",
                    exposure_category="GEOGRAPHY",
                    valid_from=exec_anchor,
                    expected_sign=1,
                    revenue_share_pct=geo.revenue_share_pct,
                    exposure_weight=_q6(geo.revenue_share_pct / Decimal("100")),
                    reported_currency=geo.reported_currency,
                    reporting_period=geo.reporting_period,
                    normalization_method=geo.normalization_method,
                    hypothesis_description=(
                        f"{primary_tkr} {geo.region_label} revenue share ({geo.revenue_share_pct}%) from SEC 10-K/20-F."
                    ),
                    evidence_source_ref=geo.source_ref,
                    evidence_published_at_utc=geo.published_at_utc,
                    hypothesis_status="PENDING",
                )

    persisted_count = 0
    ordered_candidates = sorted(candidates.values(), key=lambda c: (c.entity_id, c.factor_code, c.valid_from))
    for cand in ordered_candidates:
        upsert_exposure_hypothesis(session, cand)
        persisted_count += 1

    return {
        "entities_evaluated": len(entities),
        "sec_geography_checked": sec_checked,
        "sec_geography_extracted": geo_extracted,
        "hypotheses_persisted": persisted_count,
    }
