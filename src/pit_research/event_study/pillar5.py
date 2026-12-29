import math
from datetime import UTC, date, datetime
from typing import Any, Literal
from uuid import NAMESPACE_URL, UUID, uuid5

from pydantic import BaseModel, Field

from pit_research.db.temporal import ensure_utc, is_valid_at

CALCULATION_VERSION = "pillar5_v1.0.0"
RETURN_CONVENTION = "T0_OPEN_TO_CLOSE_TK_CLOSE_TO_CLOSE_SIMPLE"
STANDARD_HORIZONS: tuple[int, ...] = (0, 1, 5, 30)

HorizonResultStatus = Literal[
    "COMPLETE",
    "INCOMPLETE",
    "DELISTED_PARTIAL",
    "SUSPENDED_PARTIAL",
    "NO_BENCHMARK_DATA",
    "LOOKAHEAD_REJECTED",
    "INVALID_PRICE",
]


class BenchmarkSpec(BaseModel):
    benchmark_id: str
    yahoo_symbol: str
    market: Literal["US", "IN"]
    exchange: str
    benchmark_kind: Literal["BROAD", "SECTOR"]
    sector_name: str | None = None
    inception_date: date


BROAD_BENCHMARKS: dict[Literal["US", "IN"], BenchmarkSpec] = {
    "US": BenchmarkSpec(
        benchmark_id="^GSPC",
        yahoo_symbol="^GSPC",
        market="US",
        exchange="XNYS",
        benchmark_kind="BROAD",
        inception_date=date(1957, 3, 4),
    ),
    "IN": BenchmarkSpec(
        benchmark_id="^NSEI",
        yahoo_symbol="^NSEI",
        market="IN",
        exchange="XNSE",
        benchmark_kind="BROAD",
        inception_date=date(1996, 4, 22),
    ),
}

US_SECTOR_BENCHMARKS: dict[str, BenchmarkSpec] = {
    "Information Technology": BenchmarkSpec(
        benchmark_id="XLK",
        yahoo_symbol="XLK",
        market="US",
        exchange="XNYS",
        benchmark_kind="SECTOR",
        sector_name="Information Technology",
        inception_date=date(1998, 12, 16),
    ),
    "Financials": BenchmarkSpec(
        benchmark_id="XLF",
        yahoo_symbol="XLF",
        market="US",
        exchange="XNYS",
        benchmark_kind="SECTOR",
        sector_name="Financials",
        inception_date=date(1998, 12, 16),
    ),
    "Health Care": BenchmarkSpec(
        benchmark_id="XLV",
        yahoo_symbol="XLV",
        market="US",
        exchange="XNYS",
        benchmark_kind="SECTOR",
        sector_name="Health Care",
        inception_date=date(1998, 12, 16),
    ),
    "Consumer Discretionary": BenchmarkSpec(
        benchmark_id="XLY",
        yahoo_symbol="XLY",
        market="US",
        exchange="XNYS",
        benchmark_kind="SECTOR",
        sector_name="Consumer Discretionary",
        inception_date=date(1998, 12, 16),
    ),
    "Consumer Staples": BenchmarkSpec(
        benchmark_id="XLP",
        yahoo_symbol="XLP",
        market="US",
        exchange="XNYS",
        benchmark_kind="SECTOR",
        sector_name="Consumer Staples",
        inception_date=date(1998, 12, 16),
    ),
    "Energy": BenchmarkSpec(
        benchmark_id="XLE",
        yahoo_symbol="XLE",
        market="US",
        exchange="XNYS",
        benchmark_kind="SECTOR",
        sector_name="Energy",
        inception_date=date(1998, 12, 16),
    ),
    "Industrials": BenchmarkSpec(
        benchmark_id="XLI",
        yahoo_symbol="XLI",
        market="US",
        exchange="XNYS",
        benchmark_kind="SECTOR",
        sector_name="Industrials",
        inception_date=date(1998, 12, 16),
    ),
    "Materials": BenchmarkSpec(
        benchmark_id="XLB",
        yahoo_symbol="XLB",
        market="US",
        exchange="XNYS",
        benchmark_kind="SECTOR",
        sector_name="Materials",
        inception_date=date(1998, 12, 16),
    ),
    "Utilities": BenchmarkSpec(
        benchmark_id="XLU",
        yahoo_symbol="XLU",
        market="US",
        exchange="XNYS",
        benchmark_kind="SECTOR",
        sector_name="Utilities",
        inception_date=date(1998, 12, 16),
    ),
    "Real Estate": BenchmarkSpec(
        benchmark_id="XLRE",
        yahoo_symbol="XLRE",
        market="US",
        exchange="XNYS",
        benchmark_kind="SECTOR",
        sector_name="Real Estate",
        inception_date=date(2015, 10, 8),
    ),
    "Communication Services": BenchmarkSpec(
        benchmark_id="XLC",
        yahoo_symbol="XLC",
        market="US",
        exchange="XNYS",
        benchmark_kind="SECTOR",
        sector_name="Communication Services",
        inception_date=date(2018, 6, 18),
    ),
}

IN_SECTOR_BENCHMARKS: dict[str, BenchmarkSpec] = {
    "Financial Services": BenchmarkSpec(
        benchmark_id="NIFTY_FIN_SERVICE.NS",
        yahoo_symbol="NIFTY_FIN_SERVICE.NS",
        market="IN",
        exchange="XNSE",
        benchmark_kind="SECTOR",
        sector_name="Financial Services",
        inception_date=date(2011, 9, 7),
    ),
    "Information Technology": BenchmarkSpec(
        benchmark_id="^CNXIT",
        yahoo_symbol="^CNXIT",
        market="IN",
        exchange="XNSE",
        benchmark_kind="SECTOR",
        sector_name="Information Technology",
        inception_date=date(2007, 9, 17),
    ),
    "Oil Gas & Consumable Fuels": BenchmarkSpec(
        benchmark_id="^CNXENERGY",
        yahoo_symbol="^CNXENERGY",
        market="IN",
        exchange="XNSE",
        benchmark_kind="SECTOR",
        sector_name="Oil Gas & Consumable Fuels",
        inception_date=date(2007, 9, 17),
    ),
    "Power": BenchmarkSpec(
        benchmark_id="^CNXENERGY",
        yahoo_symbol="^CNXENERGY",
        market="IN",
        exchange="XNSE",
        benchmark_kind="SECTOR",
        sector_name="Power",
        inception_date=date(2007, 9, 17),
    ),
    "Fast Moving Consumer Goods": BenchmarkSpec(
        benchmark_id="^CNXFMCG",
        yahoo_symbol="^CNXFMCG",
        market="IN",
        exchange="XNSE",
        benchmark_kind="SECTOR",
        sector_name="Fast Moving Consumer Goods",
        inception_date=date(2007, 9, 17),
    ),
    "Automobile and Auto Components": BenchmarkSpec(
        benchmark_id="^CNXAUTO",
        yahoo_symbol="^CNXAUTO",
        market="IN",
        exchange="XNSE",
        benchmark_kind="SECTOR",
        sector_name="Automobile and Auto Components",
        inception_date=date(2011, 7, 12),
    ),
    "Healthcare": BenchmarkSpec(
        benchmark_id="^CNXPHARMA",
        yahoo_symbol="^CNXPHARMA",
        market="IN",
        exchange="XNSE",
        benchmark_kind="SECTOR",
        sector_name="Healthcare",
        inception_date=date(2007, 9, 17),
    ),
    "Metals & Mining": BenchmarkSpec(
        benchmark_id="^CNXMETAL",
        yahoo_symbol="^CNXMETAL",
        market="IN",
        exchange="XNSE",
        benchmark_kind="SECTOR",
        sector_name="Metals & Mining",
        inception_date=date(2011, 7, 12),
    ),
    "Construction": BenchmarkSpec(
        benchmark_id="^CNXINFRA",
        yahoo_symbol="^CNXINFRA",
        market="IN",
        exchange="XNSE",
        benchmark_kind="SECTOR",
        sector_name="Construction",
        inception_date=date(2007, 9, 17),
    ),
    "Construction Materials": BenchmarkSpec(
        benchmark_id="^CNXINFRA",
        yahoo_symbol="^CNXINFRA",
        market="IN",
        exchange="XNSE",
        benchmark_kind="SECTOR",
        sector_name="Construction Materials",
        inception_date=date(2007, 9, 17),
    ),
    "Capital Goods": BenchmarkSpec(
        benchmark_id="^CNXINFRA",
        yahoo_symbol="^CNXINFRA",
        market="IN",
        exchange="XNSE",
        benchmark_kind="SECTOR",
        sector_name="Capital Goods",
        inception_date=date(2007, 9, 17),
    ),
    "Telecommunication": BenchmarkSpec(
        benchmark_id="^CNXINFRA",
        yahoo_symbol="^CNXINFRA",
        market="IN",
        exchange="XNSE",
        benchmark_kind="SECTOR",
        sector_name="Telecommunication",
        inception_date=date(2007, 9, 17),
    ),
    "Consumer Durables": BenchmarkSpec(
        benchmark_id="^CNXCONSUM",
        yahoo_symbol="^CNXCONSUM",
        market="IN",
        exchange="XNSE",
        benchmark_kind="SECTOR",
        sector_name="Consumer Durables",
        inception_date=date(2011, 7, 12),
    ),
    "Consumer Services": BenchmarkSpec(
        benchmark_id="^CNXCONSUM",
        yahoo_symbol="^CNXCONSUM",
        market="IN",
        exchange="XNSE",
        benchmark_kind="SECTOR",
        sector_name="Consumer Services",
        inception_date=date(2011, 7, 12),
    ),
}

SIC_TO_US_SECTOR: tuple[tuple[str, str], ...] = (
    ("BANK", "Financials"),
    ("INSURANCE", "Financials"),
    ("FINANC", "Financials"),
    ("INVESTMENT", "Financials"),
    ("PHARMA", "Health Care"),
    ("MEDICAL", "Health Care"),
    ("BIOLOG", "Health Care"),
    ("HOSPITAL", "Health Care"),
    ("HEALTH", "Health Care"),
    ("SEMICONDUCTOR", "Information Technology"),
    ("SOFTWARE", "Information Technology"),
    ("COMPUTER", "Information Technology"),
    ("ELECTRONIC", "Information Technology"),
    ("PETROLEUM", "Energy"),
    ("OIL", "Energy"),
    ("GAS", "Energy"),
    ("ELECTRIC", "Utilities"),
    ("WATER", "Utilities"),
    ("RETAIL", "Consumer Discretionary"),
    ("AUTOMOBILE", "Consumer Discretionary"),
    ("FURNITURE", "Consumer Discretionary"),
    ("BEVERAGE", "Consumer Staples"),
    ("FOOD", "Consumer Staples"),
    ("SOAP", "Consumer Staples"),
    ("REAL ESTATE", "Real Estate"),
    ("TELECOM", "Communication Services"),
    ("COMMUNICATION", "Communication Services"),
    ("CHEMICAL", "Materials"),
    ("AEROSPACE", "Industrials"),
    ("MACHINERY", "Industrials"),
)


class PriceBar(BaseModel):
    trade_date: date
    open: float | None = None
    close: float | None = None
    raw_close: float | None = None
    adjusted_close: float | None = None
    split_factor: float | None = None
    face_value: float | None = None
    adjustment_method: Literal["SPLIT_AND_DIVIDEND_TOTAL_RETURN", "RAW_UNADJUSTED", "SPLIT_ONLY"] = (
        "SPLIT_AND_DIVIDEND_TOTAL_RETURN"
    )
    is_missing: bool = False


class MetadataStateInterval(BaseModel):
    valid_from: datetime
    valid_to: datetime | None = None
    listing_status: str
    sector: str | None = None
    industry: str | None = None
    primary_exchange: str = "XNAS"


class CorporateActionWindowEvent(BaseModel):
    action_id: UUID | None = None
    action_type: str
    ex_date: date
    effective_date: date | None = None
    announced_at: datetime | None = None
    split_ratio: float | None = None
    cash_amount: float | None = None
    delisting_payout_price: float | None = None
    successor_entity_id: UUID | None = None
    adjustment_methodology: str = "SPLIT_AND_DIVIDEND_TOTAL_RETURN"
    source_provider: str = "db"
    metadata_json: dict[str, Any] = Field(default_factory=dict)


class HorizonStudyInput(BaseModel):
    event_id: UUID
    entity_id: UUID
    ticker: str
    market: Literal["US", "IN"]
    exchange: str
    published_at_utc: datetime
    next_exec_session_open_utc: datetime
    event_date: date
    benchmark_id: str | None = None
    sector_benchmark_id: str | None = None
    stock_bars: list[PriceBar]
    market_benchmark_bars: list[PriceBar]
    sector_benchmark_bars: list[PriceBar] = Field(default_factory=list)
    session_dates: list[date] = Field(default_factory=list)
    metadata_intervals: list[MetadataStateInterval] = Field(default_factory=list)
    corporate_actions: list[CorporateActionWindowEvent] = Field(default_factory=list)
    horizons: tuple[int, ...] = STANDARD_HORIZONS
    return_type: Literal["SIMPLE"] = "SIMPLE"
    price_basis: Literal["SPLIT_AND_DIVIDEND_TOTAL_RETURN", "RAW_UNADJUSTED", "SPLIT_ONLY"] = (
        "SPLIT_AND_DIVIDEND_TOTAL_RETURN"
    )
    calculation_version: str = CALCULATION_VERSION


class HorizonStudyOutput(BaseModel):
    result_id: UUID
    event_id: UUID
    entity_id: UUID
    exchange: str
    event_anchor_utc: datetime
    benchmark_id: str
    sector_benchmark_id: str | None = None
    horizon_days: int
    market_adjusted_ar: float | None = None
    sector_adjusted_ar: float | None = None
    market_car: float | None = None
    sector_car: float | None = None
    market_bhar: float | None = None
    sector_bhar: float | None = None
    delisted_in_window: bool = False
    suspended_in_window: bool = False
    missing_price_data: bool = False
    missing_benchmark_data: bool = False
    corporate_action_in_window: bool = False
    result_status: HorizonResultStatus
    data_quality_flags: dict[str, Any] = Field(default_factory=dict)
    calculation_version: str
    calculated_at: datetime


def _deterministic_result_id(event_id: UUID, horizon_days: int, benchmark_id: str, calculation_version: str) -> UUID:
    return uuid5(NAMESPACE_URL, f"es_result:{event_id}:{horizon_days}:{benchmark_id}:{calculation_version}")


def _is_valid_price(value: float | None) -> bool:
    return value is not None and math.isfinite(value) and value > 0.0


def _compound_simple_returns(returns: list[float]) -> float:
    if not returns:
        return 0.0
    if any(r <= -1.0 for r in returns):
        product = 1.0
        for r in returns:
            product *= max(0.0, 1.0 + r)
        return product - 1.0
    log_sum = math.fsum(math.log1p(r) for r in returns)
    return math.expm1(log_sum)


def _normalize_sector_name(market: Literal["US", "IN"], raw_sector: str | None) -> str | None:
    if not raw_sector:
        return None
    cleaned = raw_sector.strip()
    if market == "US":
        if cleaned in US_SECTOR_BENCHMARKS:
            return cleaned
        upper = cleaned.upper()
        for key, mapped in SIC_TO_US_SECTOR:
            if key in upper:
                return mapped
        return None
    if cleaned in IN_SECTOR_BENCHMARKS:
        return cleaned
    return None


def resolve_pit_benchmarks(
    market: Literal["US", "IN"],
    metadata_intervals: list[MetadataStateInterval],
    published_at_utc: datetime,
    event_date: date,
) -> tuple[BenchmarkSpec, BenchmarkSpec | None, dict[str, Any]]:
    broad = BROAD_BENCHMARKS[market]
    pub_utc = ensure_utc(published_at_utc)
    active_meta = next(
        (m for m in metadata_intervals if is_valid_at(ensure_utc(m.valid_from), m.valid_to, pub_utc)),
        None,
    )
    sector_raw = active_meta.sector if active_meta is not None else None
    normalized_sector = _normalize_sector_name(market, sector_raw)
    sector_map = US_SECTOR_BENCHMARKS if market == "US" else IN_SECTOR_BENCHMARKS
    candidate = sector_map.get(normalized_sector) if normalized_sector else None

    flags: dict[str, Any] = {
        "pit_metadata_found": active_meta is not None,
        "pit_sector_raw": sector_raw,
        "pit_sector_normalized": normalized_sector,
        "sector_benchmark_not_yet_incepted": False,
    }
    if candidate is None:
        return broad, None, flags
    if event_date < candidate.inception_date:
        flags["sector_benchmark_not_yet_incepted"] = True
        flags["skipped_sector_benchmark_id"] = candidate.benchmark_id
        flags["sector_benchmark_inception_date"] = candidate.inception_date.isoformat()
        return broad, None, flags
    return broad, candidate, flags


def _resolve_bar_close(bar: PriceBar, price_basis: str) -> float | None:
    if price_basis == "RAW_UNADJUSTED":
        if _is_valid_price(bar.raw_close):
            return bar.raw_close
        return bar.close
    if _is_valid_price(bar.adjusted_close):
        return bar.adjusted_close
    return bar.close


def _extract_delisting_payout(ca: CorporateActionWindowEvent) -> float | None:
    if _is_valid_price(ca.delisting_payout_price):
        return ca.delisting_payout_price
    if _is_valid_price(ca.cash_amount):
        return ca.cash_amount
    raw = ca.metadata_json.get("delisting_payout_price")
    if isinstance(raw, (int, float)) and _is_valid_price(float(raw)):
        return float(raw)
    return None


def _compute_session_simple_return(
    bar: PriceBar | None,
    prev_bar: PriceBar | None,
    rel_day: int,
    price_basis: str,
    actions_on_date: list[CorporateActionWindowEvent],
) -> tuple[float | None, bool, bool, bool]:
    if bar is None or bar.is_missing:
        return None, True, False, False

    cur_close = _resolve_bar_close(bar, price_basis)
    if not _is_valid_price(cur_close):
        return None, True, True, False
    assert cur_close is not None

    if rel_day == 0:
        if _is_valid_price(bar.open) and bar.open is not None:
            open_base = bar.open
            if price_basis == "SPLIT_AND_DIVIDEND_TOTAL_RETURN" and _is_valid_price(bar.close) and bar.close:
                ratio = cur_close / bar.close
                open_base = bar.open * ratio
            return (cur_close / open_base) - 1.0, False, False, False
        return None, True, True, False

    if prev_bar is None or prev_bar.is_missing:
        return None, True, False, False
    prev_close = _resolve_bar_close(prev_bar, price_basis)
    if not _is_valid_price(prev_close):
        return None, True, True, False
    assert prev_close is not None

    if price_basis == "RAW_UNADJUSTED":
        adjusted_prev = prev_close
        split_applied = False
        for ca in actions_on_date:
            if (
                ca.action_type in ("SPLIT", "REVERSE_SPLIT", "BONUS", "FACE_VALUE_CHANGE")
                and ca.split_ratio is not None
                and math.isfinite(ca.split_ratio)
                and ca.split_ratio > 0
            ):
                adjusted_prev = adjusted_prev / ca.split_ratio
                split_applied = True
        return (cur_close / adjusted_prev) - 1.0, False, False, split_applied

    return (cur_close / prev_close) - 1.0, False, False, False


class HorizonEventStudyEngine:
    """Point-in-Time horizon event-study engine computing CAR and BHAR."""

    def evaluate_event(self, inp: HorizonStudyInput) -> list[HorizonStudyOutput]:
        now_utc = datetime.now(UTC)
        pub_utc = ensure_utc(inp.published_at_utc)
        anchor_utc = ensure_utc(inp.next_exec_session_open_utc)
        broad_spec, pit_sector_spec, bench_flags = resolve_pit_benchmarks(
            inp.market, inp.metadata_intervals, pub_utc, inp.event_date
        )
        benchmark_id = inp.benchmark_id or broad_spec.benchmark_id
        sector_benchmark_id = (
            inp.sector_benchmark_id
            if inp.sector_benchmark_id is not None
            else (pit_sector_spec.benchmark_id if pit_sector_spec is not None else None)
        )

        if anchor_utc < pub_utc:
            return [
                HorizonStudyOutput(
                    result_id=_deterministic_result_id(inp.event_id, h, benchmark_id, inp.calculation_version),
                    event_id=inp.event_id,
                    entity_id=inp.entity_id,
                    exchange=inp.exchange,
                    event_anchor_utc=anchor_utc,
                    benchmark_id=benchmark_id,
                    sector_benchmark_id=sector_benchmark_id,
                    horizon_days=h,
                    result_status="LOOKAHEAD_REJECTED",
                    data_quality_flags={
                        "lookahead_violation": True,
                        "published_at_utc": pub_utc.isoformat(),
                        "next_exec_session_open_utc": anchor_utc.isoformat(),
                        "return_convention": RETURN_CONVENTION,
                    },
                    calculation_version=inp.calculation_version,
                    calculated_at=now_utc,
                )
                for h in inp.horizons
            ]

        stock_by_date = {b.trade_date: b for b in inp.stock_bars}
        mkt_by_date = {b.trade_date: b for b in inp.market_benchmark_bars}
        sec_by_date = {b.trade_date: b for b in inp.sector_benchmark_bars}
        sessions = sorted(inp.session_dates) if inp.session_dates else sorted(mkt_by_date)
        if inp.event_date not in sessions:
            return [
                HorizonStudyOutput(
                    result_id=_deterministic_result_id(inp.event_id, h, benchmark_id, inp.calculation_version),
                    event_id=inp.event_id,
                    entity_id=inp.entity_id,
                    exchange=inp.exchange,
                    event_anchor_utc=anchor_utc,
                    benchmark_id=benchmark_id,
                    sector_benchmark_id=sector_benchmark_id,
                    horizon_days=h,
                    missing_price_data=inp.event_date not in stock_by_date,
                    missing_benchmark_data=inp.event_date not in mkt_by_date,
                    result_status="NO_BENCHMARK_DATA" if inp.event_date not in mkt_by_date else "INCOMPLETE",
                    data_quality_flags={
                        **bench_flags,
                        "anchor_session_missing_from_calendar": True,
                        "event_date": inp.event_date.isoformat(),
                        "return_convention": RETURN_CONVENTION,
                        "price_basis": inp.price_basis,
                        "return_type": inp.return_type,
                    },
                    calculation_version=inp.calculation_version,
                    calculated_at=now_utc,
                )
                for h in inp.horizons
            ]

        t0_idx = sessions.index(inp.event_date)
        actions_by_date: dict[date, list[CorporateActionWindowEvent]] = {}
        for ca in inp.corporate_actions:
            actions_by_date.setdefault(ca.ex_date, []).append(ca)
            if ca.effective_date is not None and ca.effective_date != ca.ex_date:
                actions_by_date.setdefault(ca.effective_date, []).append(ca)

        results: list[HorizonStudyOutput] = []
        for horizon in inp.horizons:
            target_idx = t0_idx + horizon
            window_complete_dates = target_idx < len(sessions)
            end_idx = min(target_idx, len(sessions) - 1)
            window_dates = sessions[t0_idx : end_idx + 1]

            delisted_in_window = False
            suspended_in_window = False
            missing_price = not window_complete_dates
            missing_benchmark = not window_complete_dates
            invalid_price = False
            ca_in_window = False
            double_adj_prevented = inp.price_basis != "RAW_UNADJUSTED"
            delisting_return_applied = False
            detected_ca_types: list[str] = []

            stock_rets: list[float] = []
            mkt_rets: list[float] = []
            sec_rets: list[float] = []
            mkt_ars: list[float] = []
            sec_ars: list[float] = []
            has_all_sector_bars = bool(sector_benchmark_id and sec_by_date)

            for offset, s_date in enumerate(window_dates):
                day_actions = actions_by_date.get(s_date, [])
                if day_actions:
                    ca_in_window = True
                    for ca in day_actions:
                        if ca.action_type not in detected_ca_types:
                            detected_ca_types.append(ca.action_type)
                        if ca.action_type in ("DELISTING", "MERGER", "ACQUISITION"):
                            delisted_in_window = True
                        if ca.action_type in ("RESTRUCTURING",):
                            for iv in inp.metadata_intervals:
                                if iv.listing_status == "SUSPENDED":
                                    suspended_in_window = True

                for iv in inp.metadata_intervals:
                    iv_start = ensure_utc(iv.valid_from).date()
                    if iv_start <= s_date and (iv.valid_to is None or s_date < ensure_utc(iv.valid_to).date()):
                        if iv.listing_status in ("DELISTED", "MERGED", "ACQUIRED"):
                            delisted_in_window = True
                        elif iv.listing_status == "SUSPENDED":
                            suspended_in_window = True

                prev_s_date = sessions[t0_idx + offset - 1] if (t0_idx + offset - 1) >= 0 else None
                cur_stock = stock_by_date.get(s_date)
                prev_stock = stock_by_date.get(prev_s_date) if prev_s_date else None
                cur_mkt = mkt_by_date.get(s_date)
                prev_mkt = mkt_by_date.get(prev_s_date) if prev_s_date else None

                s_ret, s_miss, s_inv, _ = _compute_session_simple_return(
                    cur_stock, prev_stock, offset, inp.price_basis, day_actions
                )
                if s_ret is None and day_actions and prev_stock is not None and not prev_stock.is_missing:
                    prev_close = _resolve_bar_close(prev_stock, inp.price_basis)
                    for ca in day_actions:
                        payout = _extract_delisting_payout(ca)
                        if payout is not None and _is_valid_price(prev_close):
                            assert prev_close is not None
                            s_ret = (payout / prev_close) - 1.0
                            s_miss = False
                            s_inv = False
                            delisted_in_window = True
                            delisting_return_applied = True
                            break

                m_ret, m_miss, m_inv, _ = _compute_session_simple_return(
                    cur_mkt, prev_mkt, offset, inp.price_basis, []
                )

                if s_miss:
                    missing_price = True
                if s_inv or m_inv:
                    invalid_price = True
                if m_miss:
                    missing_benchmark = True

                if sector_benchmark_id and sec_by_date:
                    cur_sec = sec_by_date.get(s_date)
                    prev_sec = sec_by_date.get(prev_s_date) if prev_s_date else None
                    sec_ret, sec_miss, _, _ = _compute_session_simple_return(
                        cur_sec, prev_sec, offset, inp.price_basis, []
                    )
                    if sec_miss or sec_ret is None:
                        has_all_sector_bars = False
                    else:
                        sec_rets.append(sec_ret)

                if s_ret is not None and m_ret is not None:
                    stock_rets.append(s_ret)
                    mkt_rets.append(m_ret)
                    mkt_ars.append(s_ret - m_ret)
                    if has_all_sector_bars and len(sec_rets) == len(mkt_rets):
                        sec_ars.append(s_ret - sec_rets[-1])

                if delisted_in_window and s_miss and not delisting_return_applied:
                    break

            complete_obs = (
                window_complete_dates
                and len(mkt_ars) == len(window_dates)
                and not missing_price
                and not missing_benchmark
                and not invalid_price
            )

            if delisted_in_window and not complete_obs:
                status: HorizonResultStatus = "DELISTED_PARTIAL"
            elif suspended_in_window and not complete_obs:
                status = "SUSPENDED_PARTIAL"
            elif invalid_price:
                status = "INVALID_PRICE"
            elif missing_benchmark and not mkt_rets:
                status = "NO_BENCHMARK_DATA"
            elif complete_obs:
                status = "COMPLETE"
            else:
                status = "INCOMPLETE"

            if complete_obs or (delisting_return_applied and len(mkt_ars) > 0 and len(mkt_ars) == len(stock_rets)):
                market_adjusted_ar: float | None = mkt_ars[-1] if mkt_ars else None
                market_car: float | None = math.fsum(mkt_ars)
                market_bhar: float | None = _compound_simple_returns(stock_rets) - _compound_simple_returns(mkt_rets)
            else:
                market_adjusted_ar = None
                market_car = None
                market_bhar = None

            if (
                sector_benchmark_id
                and has_all_sector_bars
                and market_car is not None
                and len(sec_ars) == len(stock_rets)
                and len(sec_rets) == len(stock_rets)
            ):
                sector_adjusted_ar: float | None = sec_ars[-1]
                sector_car: float | None = math.fsum(sec_ars)
                sector_bhar: float | None = _compound_simple_returns(stock_rets) - _compound_simple_returns(sec_rets)
            else:
                sector_adjusted_ar = None
                sector_car = None
                sector_bhar = None

            flags = {
                **bench_flags,
                "return_convention": RETURN_CONVENTION,
                "price_basis": inp.price_basis,
                "return_type": "TOTAL_RETURN"
                if inp.price_basis == "SPLIT_AND_DIVIDEND_TOTAL_RETURN"
                else "PRICE_RETURN",
                "double_adjustment_prevented": double_adj_prevented,
                "window_sessions_expected": horizon + 1,
                "window_sessions_observed": len(mkt_ars),
                "corporate_actions_detected": detected_ca_types,
                "delisting_return_applied": delisting_return_applied,
                "invalid_price_detected": invalid_price,
                "sector_benchmark_complete": sector_car is not None,
            }

            results.append(
                HorizonStudyOutput(
                    result_id=_deterministic_result_id(inp.event_id, horizon, benchmark_id, inp.calculation_version),
                    event_id=inp.event_id,
                    entity_id=inp.entity_id,
                    exchange=inp.exchange,
                    event_anchor_utc=anchor_utc,
                    benchmark_id=benchmark_id,
                    sector_benchmark_id=sector_benchmark_id,
                    horizon_days=horizon,
                    market_adjusted_ar=market_adjusted_ar,
                    sector_adjusted_ar=sector_adjusted_ar,
                    market_car=market_car,
                    sector_car=sector_car,
                    market_bhar=market_bhar,
                    sector_bhar=sector_bhar,
                    delisted_in_window=delisted_in_window,
                    suspended_in_window=suspended_in_window,
                    missing_price_data=missing_price,
                    missing_benchmark_data=missing_benchmark,
                    corporate_action_in_window=ca_in_window,
                    result_status=status,
                    data_quality_flags=flags,
                    calculation_version=inp.calculation_version,
                    calculated_at=now_utc,
                )
            )
        return results
