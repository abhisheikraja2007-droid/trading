from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime
from math import isfinite
from typing import Literal
from uuid import UUID
from zoneinfo import ZoneInfo

import numpy as np
from pydantic import BaseModel, ConfigDict, Field, model_validator
from sqlalchemy import and_, select
from sqlalchemy.orm import Session

from pit_research.db.models import (
    EodPrice,
    EventStudyResultRecord,
    Filing,
    ForensicFlag,
    MacroRollingExposure,
)
from pit_research.db.temporal import ALLOWED_EXCHANGE_TIMEZONES, ensure_utc
from pit_research.phase2.contracts import TargetName

FEATURE_COLUMNS: tuple[str, ...] = (
    "prior_flag_count",
    "prior_high_crit_flags",
    "trailing_vol_20d",
    "trailing_ret_20d",
    "trailing_price_missing",
    "macro_beta_vix",
    "macro_beta_rates",
    "macro_beta_mkt",
    "macro_beta_vix_missing",
    "macro_beta_rates_missing",
    "macro_beta_mkt_missing",
    "is_us_market",
    "is_periodic_10k_10q",
)

PERIODIC_FILING_TYPES: frozenset[str] = frozenset(
    {
        "10-K",
        "10-K/A",
        "10-Q",
        "10-Q/A",
        "ANNUAL_RESULT",
        "ANNUAL_RESULTS",
        "QUARTERLY_RESULT",
        "QUARTERLY_RESULTS",
        "FINANCIAL_RESULTS",
    }
)

TARGET_TO_HORIZON: dict[TargetName, int] = {
    "market_car_t5": 5,
    "dir_t5": 5,
    "market_car_t30": 30,
    "dir_t30": 30,
}

MIN_TRAILING_PRICE_BARS = 5
TRAILING_PRICE_WINDOW_BARS = 21


@dataclass(frozen=True, slots=True)
class FlagInput:
    entity_id: UUID
    filing_id: UUID | None
    severity: str
    detection_status: str
    next_exec_session_open_utc: datetime


@dataclass(frozen=True, slots=True)
class PriceInput:
    entity_id: UUID
    exchange: str
    trade_date: date
    timestamp_utc: datetime
    adjustment_method: str
    close: float | None
    adjusted_close: float | None
    is_missing: bool


@dataclass(frozen=True, slots=True)
class MacroExposureInput:
    entity_id: UUID
    factor_id: str
    window_sessions: int
    as_of_utc: datetime
    valid_from: datetime
    valid_to: datetime
    rolling_beta: float | None
    exposure_status: str


class EventFeatureRow(BaseModel):
    """Point-in-Time feature vector and target record for a single filing event."""

    model_config = ConfigDict(frozen=True)

    event_id: UUID
    entity_id: UUID
    market: Literal["US", "IN"]
    exchange: str
    filing_type: str
    event_anchor_utc: datetime
    event_anchor_date: date
    horizon_days: int
    target_name: TargetName
    y_true: float | None = None
    market_car: float | None = None
    result_status: str
    features_as_of_utc: datetime
    max_source_ts_utc: datetime
    features: dict[str, float] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _validate_timestamps(self) -> "EventFeatureRow":
        anchor = ensure_utc(self.event_anchor_utc)
        as_of = ensure_utc(self.features_as_of_utc)
        max_src = ensure_utc(self.max_source_ts_utc)
        object.__setattr__(self, "event_anchor_utc", anchor)
        object.__setattr__(self, "features_as_of_utc", as_of)
        object.__setattr__(self, "max_source_ts_utc", max_src)
        return self


def _classify_macro_factor(factor_id: str) -> Literal["vix", "rates", "mkt"] | None:
    norm = factor_id.strip().upper()
    if "VIX" in norm:
        return "vix"
    if any(tok in norm for tok in ("RATE", "TNX", "10Y", "YIELD", "BOND", "GSEC", "IRX", "TBILL", "REPO")):
        return "rates"
    if any(tok in norm for tok in ("MKT", "MARKET", "GSPC", "SP500", "NSEI", "NIFTY")):
        return "mkt"
    return None


def _is_periodic_filing(filing_type: str) -> bool:
    norm = filing_type.strip().upper()
    if norm in PERIODIC_FILING_TYPES:
        return True
    return any(tok in norm for tok in ("FINANCIAL RESULT", "QUARTERLY RESULT", "ANNUAL REPORT"))


def _resolve_target(
    target_name: TargetName,
    market_car: float | None,
    result_status: str,
) -> float | None:
    if market_car is None or not isfinite(market_car) or result_status == "LOOKAHEAD_REJECTED":
        return None
    if target_name in ("market_car_t5", "market_car_t30"):
        return float(market_car)
    return 1.0 if market_car > 0.0 else 0.0


def _select_trailing_prices(
    prices: Sequence[PriceInput],
    exchange: str,
    event_anchor_date: date,
    event_anchor_utc: datetime,
) -> tuple[list[tuple[datetime, float]], datetime | None]:
    adj_bars: list[tuple[date, datetime, float]] = []
    raw_bars: list[tuple[date, datetime, float]] = []
    for bar in prices:
        if bar.is_missing or bar.exchange != exchange:
            continue
        bar_ts = ensure_utc(bar.timestamp_utc)
        if bar.trade_date >= event_anchor_date or bar_ts > event_anchor_utc:
            continue
        px = (
            bar.adjusted_close
            if bar.adjustment_method == "SPLIT_AND_DIVIDEND_TOTAL_RETURN" and bar.adjusted_close is not None
            else bar.close
        )
        if px is None or not isfinite(px) or px <= 0.0:
            continue
        if bar.adjustment_method == "SPLIT_AND_DIVIDEND_TOTAL_RETURN":
            adj_bars.append((bar.trade_date, bar_ts, float(px)))
        elif bar.adjustment_method == "RAW_UNADJUSTED":
            raw_bars.append((bar.trade_date, bar_ts, float(px)))

    chosen = adj_bars if len(adj_bars) >= MIN_TRAILING_PRICE_BARS else raw_bars
    if not chosen:
        chosen = adj_bars
    if not chosen:
        return [], None

    dedup_by_date: dict[date, tuple[datetime, float]] = {}
    for td, ts, px in chosen:
        dedup_by_date[td] = (ts, px)
    ordered_dates = sorted(dedup_by_date.keys())[-TRAILING_PRICE_WINDOW_BARS:]
    window = [dedup_by_date[d] for d in ordered_dates]
    max_ts = max(ts for ts, _ in window)
    return window, max_ts


def compute_event_features(
    event_id: UUID,
    entity_id: UUID,
    market: Literal["US", "IN"],
    exchange: str,
    filing_type: str,
    published_at_utc: datetime,
    event_anchor_utc: datetime,
    event_anchor_date: date,
    target_name: TargetName,
    horizon_days: int,
    market_car: float | None,
    result_status: str,
    flags: Sequence[FlagInput],
    prices: Sequence[PriceInput],
    macro_exposures: Sequence[MacroExposureInput],
) -> EventFeatureRow:
    """Compute a leakage-free Point-in-Time feature vector for one event."""
    pub_utc = ensure_utc(published_at_utc)
    anchor_utc = ensure_utc(event_anchor_utc)
    if pub_utc > anchor_utc:
        raise ValueError("Filing published_at_utc cannot exceed event_anchor_utc.")

    max_source_ts_utc = pub_utc

    eligible_flags: list[FlagInput] = []
    for flag in flags:
        if flag.entity_id != entity_id or flag.detection_status != "TRIGGERED":
            continue
        flag_ts = ensure_utc(flag.next_exec_session_open_utc)
        if flag_ts <= anchor_utc:
            eligible_flags.append(flag)
            if flag_ts > max_source_ts_utc:
                max_source_ts_utc = flag_ts

    prior_flag_count = float(len(eligible_flags))
    prior_high_crit_flags = float(sum(1 for f in eligible_flags if f.severity in ("HIGH", "CRITICAL")))

    price_window, max_price_ts = _select_trailing_prices(prices, exchange, event_anchor_date, anchor_utc)
    if max_price_ts is not None and max_price_ts > max_source_ts_utc:
        max_source_ts_utc = max_price_ts

    if len(price_window) >= MIN_TRAILING_PRICE_BARS:
        closes = np.array([px for _, px in price_window], dtype=np.float64)
        daily_rets = closes[1:] / closes[:-1] - 1.0
        trailing_ret_20d = float(closes[-1] / closes[0] - 1.0)
        trailing_vol_20d = float(np.std(daily_rets, ddof=1))
        trailing_price_missing = 0.0
    else:
        trailing_ret_20d = 0.0
        trailing_vol_20d = 0.0
        trailing_price_missing = 1.0

    best_macro: dict[Literal["vix", "rates", "mkt"], MacroExposureInput] = {}
    for exp in macro_exposures:
        if exp.entity_id != entity_id or exp.exposure_status != "COMPUTED":
            continue
        if exp.rolling_beta is None or not isfinite(exp.rolling_beta):
            continue
        vf = ensure_utc(exp.valid_from)
        vt = ensure_utc(exp.valid_to)
        as_of = ensure_utc(exp.as_of_utc)
        if not (vf <= anchor_utc < vt and as_of <= anchor_utc):
            continue
        bucket = _classify_macro_factor(exp.factor_id)
        if bucket is None:
            continue
        prev = best_macro.get(bucket)
        if prev is None or (as_of, exp.window_sessions, vf) > (
            ensure_utc(prev.as_of_utc),
            prev.window_sessions,
            ensure_utc(prev.valid_from),
        ):
            best_macro[bucket] = exp

    macro_buckets: tuple[Literal["vix", "rates", "mkt"], ...] = ("vix", "rates", "mkt")
    macro_values: dict[str, float] = {}
    for macro_key in macro_buckets:
        chosen_exp = best_macro.get(macro_key)
        if chosen_exp is not None and chosen_exp.rolling_beta is not None:
            macro_values[f"macro_beta_{macro_key}"] = float(chosen_exp.rolling_beta)
            macro_values[f"macro_beta_{macro_key}_missing"] = 0.0
            exp_ts = max(ensure_utc(chosen_exp.as_of_utc), ensure_utc(chosen_exp.valid_from))
            if exp_ts > max_source_ts_utc:
                max_source_ts_utc = exp_ts
        else:
            macro_values[f"macro_beta_{macro_key}"] = 0.0
            macro_values[f"macro_beta_{macro_key}_missing"] = 1.0

    if max_source_ts_utc > anchor_utc:
        raise ValueError(
            f"Feature leakage detected for event {event_id}: "
            f"max_source_ts_utc {max_source_ts_utc.isoformat()} > event_anchor_utc {anchor_utc.isoformat()}."
        )

    features: dict[str, float] = {
        "prior_flag_count": prior_flag_count,
        "prior_high_crit_flags": prior_high_crit_flags,
        "trailing_vol_20d": trailing_vol_20d,
        "trailing_ret_20d": trailing_ret_20d,
        "trailing_price_missing": trailing_price_missing,
        "macro_beta_vix": macro_values["macro_beta_vix"],
        "macro_beta_rates": macro_values["macro_beta_rates"],
        "macro_beta_mkt": macro_values["macro_beta_mkt"],
        "macro_beta_vix_missing": macro_values["macro_beta_vix_missing"],
        "macro_beta_rates_missing": macro_values["macro_beta_rates_missing"],
        "macro_beta_mkt_missing": macro_values["macro_beta_mkt_missing"],
        "is_us_market": 1.0 if market == "US" else 0.0,
        "is_periodic_10k_10q": 1.0 if _is_periodic_filing(filing_type) else 0.0,
    }

    y_true = _resolve_target(target_name, market_car, result_status)

    return EventFeatureRow(
        event_id=event_id,
        entity_id=entity_id,
        market=market,
        exchange=exchange,
        filing_type=filing_type,
        event_anchor_utc=anchor_utc,
        event_anchor_date=event_anchor_date,
        horizon_days=horizon_days,
        target_name=target_name,
        y_true=y_true,
        market_car=market_car,
        result_status=result_status,
        features_as_of_utc=max_source_ts_utc,
        max_source_ts_utc=max_source_ts_utc,
        features=features,
    )


def _anchor_date_for_filing(filing: Filing, anchor_utc: datetime) -> date:
    if filing.next_exec_session_date is not None:
        return filing.next_exec_session_date
    tz_name = ALLOWED_EXCHANGE_TIMEZONES.get(filing.exchange, "UTC")
    return anchor_utc.astimezone(ZoneInfo(tz_name)).date()


def build_pit_feature_matrix(
    session: Session,
    target_name: TargetName,
    market: Literal["US", "IN"] | None = None,
    calculation_version: str | None = None,
    benchmark_id: str | None = None,
) -> list[EventFeatureRow]:
    """Load event study targets and assemble strictly Point-in-Time features from MariaDB."""
    horizon_days = TARGET_TO_HORIZON[target_name]
    conds = [EventStudyResultRecord.horizon_days == horizon_days]
    if market is not None:
        conds.append(Filing.market == market)
    if calculation_version is not None:
        conds.append(EventStudyResultRecord.calculation_version == calculation_version)
    if benchmark_id is not None:
        conds.append(EventStudyResultRecord.benchmark_id == benchmark_id)

    joined_rows = session.execute(
        select(EventStudyResultRecord, Filing)
        .join(Filing, EventStudyResultRecord.event_id == Filing.filing_id)
        .where(and_(*conds))
        .order_by(
            EventStudyResultRecord.event_anchor_utc.asc(),
            EventStudyResultRecord.event_id.asc(),
            EventStudyResultRecord.calculated_at.desc(),
        )
    ).all()

    dedup_events: dict[UUID, tuple[EventStudyResultRecord, Filing]] = {}
    for res_rec, filing_rec in joined_rows:
        if res_rec.event_id not in dedup_events:
            dedup_events[res_rec.event_id] = (res_rec, filing_rec)

    if not dedup_events:
        return []

    ordered_events = sorted(
        dedup_events.values(),
        key=lambda pair: (ensure_utc(pair[0].event_anchor_utc), pair[0].event_id),
    )
    entity_ids = sorted({res.entity_id for res, _ in ordered_events})

    flag_rows = (
        session.execute(
            select(ForensicFlag).where(
                and_(
                    ForensicFlag.entity_id.in_(entity_ids),
                    ForensicFlag.detection_status == "TRIGGERED",
                )
            )
        )
        .scalars()
        .all()
    )
    flags_by_entity: dict[UUID, list[FlagInput]] = defaultdict(list)
    for f in flag_rows:
        flags_by_entity[f.entity_id].append(
            FlagInput(
                entity_id=f.entity_id,
                filing_id=f.filing_id,
                severity=f.severity,
                detection_status=f.detection_status,
                next_exec_session_open_utc=ensure_utc(f.next_exec_session_open_utc),
            )
        )

    price_rows = (
        session.execute(
            select(EodPrice)
            .where(
                and_(
                    EodPrice.entity_id.in_(entity_ids),
                    EodPrice.is_missing.is_(False),
                    EodPrice.adjustment_method.in_(("SPLIT_AND_DIVIDEND_TOTAL_RETURN", "RAW_UNADJUSTED")),
                )
            )
            .order_by(EodPrice.trade_date.asc())
        )
        .scalars()
        .all()
    )
    prices_by_entity: dict[UUID, list[PriceInput]] = defaultdict(list)
    for p in price_rows:
        prices_by_entity[p.entity_id].append(
            PriceInput(
                entity_id=p.entity_id,
                exchange=p.exchange,
                trade_date=p.trade_date,
                timestamp_utc=ensure_utc(p.timestamp),
                adjustment_method=p.adjustment_method,
                close=float(p.close) if p.close is not None else None,
                adjusted_close=float(p.adjusted_close) if p.adjusted_close is not None else None,
                is_missing=bool(p.is_missing),
            )
        )

    macro_rows = (
        session.execute(
            select(MacroRollingExposure).where(
                and_(
                    MacroRollingExposure.entity_id.in_(entity_ids),
                    MacroRollingExposure.exposure_status == "COMPUTED",
                )
            )
        )
        .scalars()
        .all()
    )
    macro_by_entity: dict[UUID, list[MacroExposureInput]] = defaultdict(list)
    for m in macro_rows:
        macro_by_entity[m.entity_id].append(
            MacroExposureInput(
                entity_id=m.entity_id,
                factor_id=m.factor_id,
                window_sessions=m.window_sessions,
                as_of_utc=ensure_utc(m.as_of_utc),
                valid_from=ensure_utc(m.valid_from),
                valid_to=ensure_utc(m.valid_to),
                rolling_beta=float(m.rolling_beta) if m.rolling_beta is not None else None,
                exposure_status=m.exposure_status,
            )
        )

    feature_rows: list[EventFeatureRow] = []
    for res_rec, filing_rec in ordered_events:
        anchor_utc = ensure_utc(res_rec.event_anchor_utc)
        anchor_date = _anchor_date_for_filing(filing_rec, anchor_utc)
        mkt: Literal["US", "IN"] = "US" if filing_rec.market == "US" else "IN"
        row = compute_event_features(
            event_id=res_rec.event_id,
            entity_id=res_rec.entity_id,
            market=mkt,
            exchange=res_rec.exchange,
            filing_type=filing_rec.filing_type,
            published_at_utc=ensure_utc(filing_rec.published_at_utc),
            event_anchor_utc=anchor_utc,
            event_anchor_date=anchor_date,
            target_name=target_name,
            horizon_days=horizon_days,
            market_car=float(res_rec.market_car) if res_rec.market_car is not None else None,
            result_status=res_rec.result_status,
            flags=flags_by_entity.get(res_rec.entity_id, ()),
            prices=prices_by_entity.get(res_rec.entity_id, ()),
            macro_exposures=macro_by_entity.get(res_rec.entity_id, ()),
        )
        feature_rows.append(row)

    return feature_rows
