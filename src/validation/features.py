from bisect import bisect_left
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from math import isfinite
from typing import Any, Literal
from uuid import UUID
from zoneinfo import ZoneInfo

import numpy as np
from pydantic import BaseModel, ConfigDict, Field, model_validator
from sqlalchemy import and_, select
from sqlalchemy.orm import Session

from pit_research.db.models import (
    EntityMacroExposure,
    EodPrice,
    EventStudyResultRecord,
    ExchangeCalendar,
    Filing,
    ForensicFlag,
    MacroRollingExposure,
)
from pit_research.db.temporal import ALLOWED_EXCHANGE_TIMEZONES, ensure_utc

STEP3_FEATURE_VERSION = "step3_feat_v1.0.0"

ExperimentCode = Literal["MODEL_0", "MODEL_1", "MODEL_2", "MODEL_3", "MODEL_4", "MODEL_5"]
FeatureGroupName = Literal["MARKET_ONLY", "PHASE1_EVENT", "FORENSIC_FLAG", "MACRO_EXPOSURE"]
ValidationTargetName = Literal["T5_MARKET_CAR", "T5_DIRECTION"]


class FeatureSpec(BaseModel):
    model_config = ConfigDict(frozen=True)

    feature_name: str
    feature_group: FeatureGroupName
    source_table: str
    source_record_desc: str
    availability_rule: str
    transformation: str
    feature_version: str = STEP3_FEATURE_VERSION
    missing_policy: str


STEP3_FEATURE_REGISTRY: tuple[FeatureSpec, ...] = (
    FeatureSpec(
        feature_name="trailing_ret_20d",
        feature_group="MARKET_ONLY",
        source_table="eod_prices",
        source_record_desc="SPLIT_AND_DIVIDEND_TOTAL_RETURN prior 21 session close-to-close window",
        availability_rule="trade_date < event_anchor_date AND timestamp <= prediction_as_of_utc",
        transformation="(close_{t-1} / close_{t-21}) - 1",
        missing_policy="Train-only median imputation + explicit trailing_price_missing indicator",
    ),
    FeatureSpec(
        feature_name="trailing_ret_5d",
        feature_group="MARKET_ONLY",
        source_table="eod_prices",
        source_record_desc="SPLIT_AND_DIVIDEND_TOTAL_RETURN prior 6 session close-to-close window",
        availability_rule="trade_date < event_anchor_date AND timestamp <= prediction_as_of_utc",
        transformation="(close_{t-1} / close_{t-6}) - 1",
        missing_policy="Train-only median imputation + explicit trailing_price_missing indicator",
    ),
    FeatureSpec(
        feature_name="trailing_vol_20d",
        feature_group="MARKET_ONLY",
        source_table="eod_prices",
        source_record_desc="20-session daily simple return sample standard deviation",
        availability_rule="trade_date < event_anchor_date AND timestamp <= prediction_as_of_utc",
        transformation="std(daily_returns[-20:], ddof=1)",
        missing_policy="Train-only median imputation + explicit trailing_price_missing indicator",
    ),
    FeatureSpec(
        feature_name="trailing_price_missing",
        feature_group="MARKET_ONLY",
        source_table="eod_prices",
        source_record_desc="Binary indicator when fewer than 5 valid pre-event bars exist",
        availability_rule="trade_date < event_anchor_date AND timestamp <= prediction_as_of_utc",
        transformation="1.0 if valid_bars < 5 else 0.0",
        missing_policy="Exact 0.0 or 1.0 flag; never zero-imputed return",
    ),
    FeatureSpec(
        feature_name="is_us_market",
        feature_group="MARKET_ONLY",
        source_table="filings",
        source_record_desc="Entity primary market indicator from listing exchange",
        availability_rule="published_at_utc <= prediction_as_of_utc",
        transformation="1.0 if market == US else 0.0",
        missing_policy="Always known at listing",
    ),
    FeatureSpec(
        feature_name="is_periodic_10k_10q",
        feature_group="PHASE1_EVENT",
        source_table="filings",
        source_record_desc="Filing form type indicator for 10-K/10-Q/Quarterly/Annual Results",
        availability_rule="published_at_utc <= prediction_as_of_utc",
        transformation="1.0 if periodic financial filing else 0.0",
        missing_policy="Defaults to 0.0 if non-periodic",
    ),
    FeatureSpec(
        feature_name="is_current_8k_or_corp_ann",
        feature_group="PHASE1_EVENT",
        source_table="filings",
        source_record_desc="Filing form type indicator for 8-K or Indian Exchange Announcement",
        availability_rule="published_at_utc <= prediction_as_of_utc",
        transformation="1.0 if 8-K or exchange disclosure else 0.0",
        missing_policy="Defaults to 0.0",
    ),
    FeatureSpec(
        feature_name="is_insider_form4",
        feature_group="PHASE1_EVENT",
        source_table="filings",
        source_record_desc="Form 4 or Insider/SAST disclosure indicator",
        availability_rule="published_at_utc <= prediction_as_of_utc",
        transformation="1.0 if Form 4 / insider disclosure else 0.0",
        missing_policy="Defaults to 0.0",
    ),
    FeatureSpec(
        feature_name="entity_prior_event_count_90d",
        feature_group="PHASE1_EVENT",
        source_table="filings",
        source_record_desc="Count of prior filings for the same entity in trailing 90 days",
        availability_rule="prior.published_at_utc < prediction_as_of_utc AND >= T-90d",
        transformation="count(prior filings in [T-90d, T))",
        missing_policy="0.0 if no prior filings",
    ),
    FeatureSpec(
        feature_name="prior_flag_count",
        feature_group="FORENSIC_FLAG",
        source_table="forensic_flags",
        source_record_desc="Count of TRIGGERED deterministic forensic flags executable <= T",
        availability_rule="next_exec_session_open_utc <= prediction_as_of_utc",
        transformation="count(TRIGGERED flags)",
        missing_policy="0.0 if no prior triggered flags",
    ),
    FeatureSpec(
        feature_name="prior_high_crit_flags",
        feature_group="FORENSIC_FLAG",
        source_table="forensic_flags",
        source_record_desc="Count of HIGH/CRITICAL severity forensic flags <= T",
        availability_rule="next_exec_session_open_utc <= prediction_as_of_utc",
        transformation="count(severity in {HIGH, CRITICAL})",
        missing_policy="0.0 if none",
    ),
    FeatureSpec(
        feature_name="prior_critical_flags",
        feature_group="FORENSIC_FLAG",
        source_table="forensic_flags",
        source_record_desc="Count of CRITICAL severity forensic flags <= T",
        availability_rule="next_exec_session_open_utc <= prediction_as_of_utc",
        transformation="count(severity == CRITICAL)",
        missing_policy="0.0 if none",
    ),
    FeatureSpec(
        feature_name="prior_auditor_flags",
        feature_group="FORENSIC_FLAG",
        source_table="forensic_flags",
        source_record_desc="Count of AUDITOR category flags <= T",
        availability_rule="next_exec_session_open_utc <= prediction_as_of_utc",
        transformation="count(category == AUDITOR)",
        missing_policy="0.0 if none",
    ),
    FeatureSpec(
        feature_name="prior_restatement_flags",
        feature_group="FORENSIC_FLAG",
        source_table="forensic_flags",
        source_record_desc="Count of RESTATEMENT flags <= T",
        availability_rule="next_exec_session_open_utc <= prediction_as_of_utc",
        transformation="count(category == RESTATEMENT)",
        missing_policy="0.0 if none",
    ),
    FeatureSpec(
        feature_name="prior_pledge_insider_flags",
        feature_group="FORENSIC_FLAG",
        source_table="forensic_flags",
        source_record_desc="Count of INSIDER_PLEDGE / cluster / pledge flags <= T",
        availability_rule="next_exec_session_open_utc <= prediction_as_of_utc",
        transformation="count(category == INSIDER_PLEDGE)",
        missing_policy="0.0 if none",
    ),
    FeatureSpec(
        feature_name="has_active_forensic_flag",
        feature_group="FORENSIC_FLAG",
        source_table="forensic_flags",
        source_record_desc="Binary flag indicator (1.0 when prior_flag_count >= 1)",
        availability_rule="next_exec_session_open_utc <= prediction_as_of_utc",
        transformation="1.0 if prior_flag_count >= 1 else 0.0",
        missing_policy="Exact binary state",
    ),
    FeatureSpec(
        feature_name="latest_flag_severity_score",
        feature_group="FORENSIC_FLAG",
        source_table="forensic_flags",
        source_record_desc="Maximum deterministic severity score among prior TRIGGERED flags <= T",
        availability_rule="next_exec_session_open_utc <= prediction_as_of_utc",
        transformation="max(severity_score)",
        missing_policy="0.0 if no prior triggered flags",
    ),
    FeatureSpec(
        feature_name="macro_beta_vix",
        feature_group="MACRO_EXPOSURE",
        source_table="macro_rolling_exposures",
        source_record_desc="Latest PiT rolling OLS beta to US_VIX or INDIA_VIX",
        availability_rule="valid_from <= prediction_as_of_utc < valid_to AND as_of_utc <= prediction_as_of_utc",
        transformation="rolling_beta float",
        missing_policy="NaN -> train-only median imputation + macro_beta_missing_count",
    ),
    FeatureSpec(
        feature_name="macro_beta_rates",
        feature_group="MACRO_EXPOSURE",
        source_table="macro_rolling_exposures",
        source_record_desc="Latest PiT rolling OLS beta to US_10Y_YIELD / rates factor",
        availability_rule="valid_from <= prediction_as_of_utc < valid_to AND as_of_utc <= prediction_as_of_utc",
        transformation="rolling_beta float",
        missing_policy="NaN -> train-only median imputation + macro_beta_missing_count",
    ),
    FeatureSpec(
        feature_name="macro_beta_mkt",
        feature_group="MACRO_EXPOSURE",
        source_table="macro_rolling_exposures",
        source_record_desc="Latest PiT rolling OLS beta to SP500_INDEX or NIFTY50_INDEX",
        availability_rule="valid_from <= prediction_as_of_utc < valid_to AND as_of_utc <= prediction_as_of_utc",
        transformation="rolling_beta float",
        missing_policy="NaN -> train-only median imputation + macro_beta_missing_count",
    ),
    FeatureSpec(
        feature_name="macro_beta_brent",
        feature_group="MACRO_EXPOSURE",
        source_table="macro_rolling_exposures",
        source_record_desc="Latest PiT rolling OLS beta to BRENT_CRUDE",
        availability_rule="valid_from <= prediction_as_of_utc < valid_to AND as_of_utc <= prediction_as_of_utc",
        transformation="rolling_beta float",
        missing_policy="NaN -> train-only median imputation + macro_beta_missing_count",
    ),
    FeatureSpec(
        feature_name="macro_beta_usdinr",
        feature_group="MACRO_EXPOSURE",
        source_table="macro_rolling_exposures",
        source_record_desc="Latest PiT rolling OLS beta to USD_INR",
        availability_rule="valid_from <= prediction_as_of_utc < valid_to AND as_of_utc <= prediction_as_of_utc",
        transformation="rolling_beta float",
        missing_policy="NaN -> train-only median imputation + macro_beta_missing_count",
    ),
    FeatureSpec(
        feature_name="macro_beta_missing_count",
        feature_group="MACRO_EXPOSURE",
        source_table="macro_rolling_exposures",
        source_record_desc="Count of missing macro rolling betas out of 5 factor buckets at T",
        availability_rule="valid_from <= prediction_as_of_utc < valid_to AND as_of_utc <= prediction_as_of_utc",
        transformation="count(missing macro betas)",
        missing_policy="Exact integer count 0..5",
    ),
    FeatureSpec(
        feature_name="has_confirmed_macro_exposure",
        feature_group="MACRO_EXPOSURE",
        source_table="entity_macro_exposure",
        source_record_desc="Indicator whether entity has an active disclosure hypothesis at T",
        availability_rule="evidence_published_at_utc <= T AND valid_from <= T < valid_to",
        transformation="1.0 if >= 1 active disclosure hypothesis else 0.0",
        missing_policy="Exact 0.0 or 1.0",
    ),
    FeatureSpec(
        feature_name="us_rev_geo_share_pct",
        feature_group="MACRO_EXPOSURE",
        source_table="entity_macro_exposure",
        source_record_desc="Disclosed US geographic revenue share percentage from SEC 10-K/20-F",
        availability_rule="evidence_published_at_utc <= T AND valid_from <= T < valid_to",
        transformation="revenue_share_pct / 100.0",
        missing_policy="0.0 if not disclosed in machine-readable 10-K/20-F table",
    ),
)

_MARKET_COLS = tuple(s.feature_name for s in STEP3_FEATURE_REGISTRY if s.feature_group == "MARKET_ONLY")
_EVENT_COLS = tuple(s.feature_name for s in STEP3_FEATURE_REGISTRY if s.feature_group == "PHASE1_EVENT")
_FORENSIC_COLS = tuple(s.feature_name for s in STEP3_FEATURE_REGISTRY if s.feature_group == "FORENSIC_FLAG")
_MACRO_COLS = tuple(s.feature_name for s in STEP3_FEATURE_REGISTRY if s.feature_group == "MACRO_EXPOSURE")

MODEL_FEATURE_GROUPS: dict[ExperimentCode, tuple[str, ...]] = {
    "MODEL_0": (),
    "MODEL_1": (),
    "MODEL_2": _MARKET_COLS,
    "MODEL_3": _MARKET_COLS + _EVENT_COLS,
    "MODEL_4": _MARKET_COLS + _EVENT_COLS + _FORENSIC_COLS,
    "MODEL_5": _MARKET_COLS + _EVENT_COLS + _FORENSIC_COLS + _MACRO_COLS,
}

FEATURE_SPEC_BY_NAME: dict[str, FeatureSpec] = {s.feature_name: s for s in STEP3_FEATURE_REGISTRY}

PERIODIC_FILING_TYPES: frozenset[str] = frozenset(
    {
        "10-K",
        "10-K/A",
        "10-Q",
        "10-Q/A",
        "20-F",
        "20-F/A",
        "ANNUAL_RESULT",
        "ANNUAL_RESULTS",
        "QUARTERLY_RESULT",
        "QUARTERLY_RESULTS",
        "FINANCIAL_RESULTS",
    }
)


class FeatureSourceRecord(BaseModel):
    model_config = ConfigDict(frozen=True)

    table_name: str
    record_id: str
    available_at_utc: datetime
    source_published_at_utc: datetime | None = None
    is_amendment: bool = False
    feature_names: tuple[str, ...] = ()

    @model_validator(mode="after")
    def _norm_utc(self) -> "FeatureSourceRecord":
        object.__setattr__(self, "available_at_utc", ensure_utc(self.available_at_utc))
        if self.source_published_at_utc is not None:
            object.__setattr__(self, "source_published_at_utc", ensure_utc(self.source_published_at_utc))
        return self


class Step3EventSample(BaseModel):
    model_config = ConfigDict(frozen=True)

    event_id: UUID
    entity_id: UUID
    market: Literal["US", "IN"]
    exchange: str
    filing_type: str
    benchmark_id: str
    prediction_as_of_utc: datetime
    event_start_utc: datetime
    event_anchor_date: date
    label_window_start_utc: datetime
    label_window_end_utc: datetime
    label_available_at_utc: datetime
    feature_as_of_utc: datetime
    horizon_days: int = 5
    target_name: ValidationTargetName = "T5_MARKET_CAR"
    market_car_t5: float | None = None
    y_true: float | None = None
    result_status: str = "COMPLETE"
    corporate_action_in_window: bool = False
    missing_price_data: bool = False
    missing_benchmark_data: bool = False
    features: dict[str, float] = Field(default_factory=dict)
    feature_sources: list[FeatureSourceRecord] = Field(default_factory=list)

    @model_validator(mode="after")
    def _validate_sample_timestamps(self) -> "Step3EventSample":
        pred_ts = ensure_utc(self.prediction_as_of_utc)
        ev_start = ensure_utc(self.event_start_utc)
        lw_start = ensure_utc(self.label_window_start_utc)
        lw_end = ensure_utc(self.label_window_end_utc)
        lbl_avail = ensure_utc(self.label_available_at_utc)
        feat_ts = ensure_utc(self.feature_as_of_utc)
        if lw_end < lw_start:
            raise ValueError("label_window_end_utc cannot precede label_window_start_utc.")
        if lbl_avail < lw_end:
            raise ValueError("label_available_at_utc cannot precede label_window_end_utc.")
        object.__setattr__(self, "prediction_as_of_utc", pred_ts)
        object.__setattr__(self, "event_start_utc", ev_start)
        object.__setattr__(self, "label_window_start_utc", lw_start)
        object.__setattr__(self, "label_window_end_utc", lw_end)
        object.__setattr__(self, "label_available_at_utc", lbl_avail)
        object.__setattr__(self, "feature_as_of_utc", feat_ts)
        return self


@dataclass(frozen=True, slots=True)
class Step3PriceInput:
    entity_id: UUID
    exchange: str
    trade_date: date
    timestamp_utc: datetime
    adjustment_method: str
    close: float | None
    adjusted_close: float | None
    is_missing: bool
    source_record_id: str = ""


@dataclass(frozen=True, slots=True)
class Step3FlagInput:
    flag_id: UUID
    entity_id: UUID
    category: str
    severity: str
    severity_score: float
    detection_status: str
    next_exec_session_open_utc: datetime
    published_at_utc: datetime
    source_record_id: str = ""


@dataclass(frozen=True, slots=True)
class Step3RollingMacroInput:
    exposure_id: UUID
    entity_id: UUID
    factor_code: str
    window_sessions: int
    as_of_utc: datetime
    valid_from: datetime
    valid_to: datetime
    rolling_beta: float | None
    exposure_status: str


@dataclass(frozen=True, slots=True)
class Step3HypothesisInput:
    exposure_id: UUID
    entity_id: UUID
    factor_code: str
    valid_from: datetime
    valid_to: datetime
    evidence_published_at_utc: datetime
    revenue_share_pct: float | None
    hypothesis_status: str


@dataclass(frozen=True, slots=True)
class Step3PriorFilingInput:
    filing_id: UUID
    entity_id: UUID
    filing_type: str
    published_at_utc: datetime


def _classify_macro_bucket(factor_code: str) -> str | None:
    norm = factor_code.strip().upper()
    if "VIX" in norm:
        return "vix"
    if any(k in norm for k in ("10Y", "RATE", "YIELD", "TBILL", "FED_FUNDS", "HY_SPREAD", "POLICY_RATE")):
        return "rates"
    if any(k in norm for k in ("SP500", "NIFTY50", "MKT")):
        return "mkt"
    if "BRENT" in norm:
        return "brent"
    if "USD_INR" in norm or "USDINR" in norm:
        return "usdinr"
    return None


def _is_periodic_filing(filing_type: str) -> bool:
    norm = filing_type.strip().upper()
    return norm in PERIODIC_FILING_TYPES or any(
        tok in norm for tok in ("FINANCIAL RESULT", "QUARTERLY RESULT", "ANNUAL REPORT")
    )


def _is_current_event_filing(filing_type: str) -> bool:
    norm = filing_type.strip().upper()
    return norm.startswith("8-K") or any(tok in norm for tok in ("ANNOUNCEMENT", "BOARD", "PRESS", "REGULATION"))


def _is_insider_filing(filing_type: str) -> bool:
    norm = filing_type.strip().upper()
    return norm in ("4", "4/A", "FORM 4", "SAST", "PIT") or "INSIDER" in norm


def compute_label_window_utc(
    event_date: date,
    event_start_utc: datetime,
    horizon_days: int,
    sessions_with_close: Sequence[tuple[date, datetime]],
) -> tuple[datetime, datetime, datetime]:
    start_utc = ensure_utc(event_start_utc)
    if not sessions_with_close:
        fallback_end = start_utc + timedelta(days=max(1, horizon_days) * 2)
        return start_utc, fallback_end, fallback_end

    dates = [d for d, _ in sessions_with_close]
    pos = bisect_left(dates, event_date)
    if pos < len(dates) and dates[pos] == event_date:
        target_idx = min(len(sessions_with_close) - 1, pos + horizon_days)
    else:
        target_idx = min(len(sessions_with_close) - 1, max(0, pos + horizon_days - 1))
    end_utc = ensure_utc(sessions_with_close[target_idx][1])
    if end_utc < start_utc:
        end_utc = start_utc + timedelta(hours=7)
    return start_utc, end_utc, end_utc


def compute_step3_event_sample(
    *,
    event_id: UUID,
    entity_id: UUID,
    market: Literal["US", "IN"],
    exchange: str,
    filing_type: str,
    benchmark_id: str,
    published_at_utc: datetime,
    event_anchor_utc: datetime,
    event_anchor_date: date,
    label_window_start_utc: datetime,
    label_window_end_utc: datetime,
    label_available_at_utc: datetime,
    horizon_days: int,
    target_name: ValidationTargetName,
    market_car_t5: float | None,
    result_status: str,
    corporate_action_in_window: bool,
    missing_price_data: bool,
    missing_benchmark_data: bool,
    prices: Sequence[Step3PriceInput],
    flags: Sequence[Step3FlagInput],
    rolling_macros: Sequence[Step3RollingMacroInput],
    macro_hypotheses: Sequence[Step3HypothesisInput],
    prior_filings: Sequence[Step3PriorFilingInput],
) -> Step3EventSample:
    pub_utc = ensure_utc(published_at_utc)
    pred_as_of = ensure_utc(event_anchor_utc)
    if pub_utc > pred_as_of:
        raise ValueError("Filing published_at_utc exceeds event_anchor_utc.")

    sources: list[FeatureSourceRecord] = [
        FeatureSourceRecord(
            table_name="filings",
            record_id=str(event_id),
            available_at_utc=pub_utc,
            source_published_at_utc=pub_utc,
            is_amendment=filing_type.strip().upper().endswith("/A"),
            feature_names=("is_us_market", "is_periodic_10k_10q", "is_current_8k_or_corp_ann", "is_insider_form4"),
        )
    ]
    max_source_ts = pub_utc

    adj_bars: dict[date, tuple[datetime, float, str]] = {}
    raw_bars: dict[date, tuple[datetime, float, str]] = {}
    for p in prices:
        if p.entity_id != entity_id or p.exchange != exchange or p.is_missing:
            continue
        p_ts = ensure_utc(p.timestamp_utc)
        if p.trade_date >= event_anchor_date or p_ts > pred_as_of:
            continue
        px = (
            p.adjusted_close
            if p.adjustment_method == "SPLIT_AND_DIVIDEND_TOTAL_RETURN" and p.adjusted_close is not None
            else p.close
        )
        if px is None or not isfinite(px) or px <= 0.0:
            continue
        if p.adjustment_method == "SPLIT_AND_DIVIDEND_TOTAL_RETURN":
            adj_bars[p.trade_date] = (p_ts, float(px), p.source_record_id)
        elif p.adjustment_method == "RAW_UNADJUSTED":
            raw_bars[p.trade_date] = (p_ts, float(px), p.source_record_id)

    chosen_map = adj_bars if len(adj_bars) >= 5 else raw_bars
    if not chosen_map:
        chosen_map = adj_bars
    sorted_dates = sorted(chosen_map.keys())[-21:]
    if len(sorted_dates) >= 5:
        closes = np.array([chosen_map[d][1] for d in sorted_dates], dtype=np.float64)
        daily_rets = closes[1:] / closes[:-1] - 1.0
        trailing_ret_20d = float(closes[-1] / closes[0] - 1.0)
        lookback_5 = closes[-6] if closes.size >= 6 else closes[0]
        trailing_ret_5d = float(closes[-1] / lookback_5 - 1.0)
        trailing_vol_20d = float(np.std(daily_rets, ddof=1))
        trailing_price_missing = 0.0
        last_d = sorted_dates[-1]
        p_max_ts = chosen_map[last_d][0]
        if p_max_ts > max_source_ts:
            max_source_ts = p_max_ts
        sources.append(
            FeatureSourceRecord(
                table_name="eod_prices",
                record_id=f"{entity_id}:{last_d.isoformat()}",
                available_at_utc=p_max_ts,
                source_published_at_utc=p_max_ts,
                feature_names=("trailing_ret_20d", "trailing_ret_5d", "trailing_vol_20d", "trailing_price_missing"),
            )
        )
    else:
        trailing_ret_20d = float("nan")
        trailing_ret_5d = float("nan")
        trailing_vol_20d = float("nan")
        trailing_price_missing = 1.0

    cutoff_90d = pub_utc - timedelta(days=90)
    prior_90d = [
        pf
        for pf in prior_filings
        if pf.entity_id == entity_id
        and pf.filing_id != event_id
        and cutoff_90d <= ensure_utc(pf.published_at_utc) < pub_utc
    ]
    entity_prior_event_count_90d = float(len(prior_90d))

    elig_flags: list[Step3FlagInput] = []
    for fl in flags:
        if fl.entity_id != entity_id or fl.detection_status != "TRIGGERED":
            continue
        fl_exec = ensure_utc(fl.next_exec_session_open_utc)
        fl_pub = ensure_utc(fl.published_at_utc)
        if fl_exec <= pred_as_of and fl_pub <= pred_as_of:
            elig_flags.append(fl)
            eff_fl_ts = max(fl_exec, fl_pub)
            if eff_fl_ts > max_source_ts:
                max_source_ts = eff_fl_ts
            sources.append(
                FeatureSourceRecord(
                    table_name="forensic_flags",
                    record_id=str(fl.flag_id),
                    available_at_utc=eff_fl_ts,
                    source_published_at_utc=fl_pub,
                    feature_names=("prior_flag_count", "prior_high_crit_flags", "latest_flag_severity_score"),
                )
            )

    prior_flag_count = float(len(elig_flags))
    prior_high_crit_flags = float(sum(1 for f in elig_flags if f.severity in ("HIGH", "CRITICAL")))
    prior_critical_flags = float(sum(1 for f in elig_flags if f.severity == "CRITICAL"))
    prior_auditor_flags = float(sum(1 for f in elig_flags if f.category == "AUDITOR"))
    prior_restatement_flags = float(sum(1 for f in elig_flags if f.category == "RESTATEMENT"))
    prior_pledge_insider_flags = float(sum(1 for f in elig_flags if f.category == "INSIDER_PLEDGE"))
    has_active_forensic_flag = 1.0 if elig_flags else 0.0
    latest_flag_severity_score = max((f.severity_score for f in elig_flags), default=0.0)

    best_macro: dict[str, Step3RollingMacroInput] = {}
    for m in rolling_macros:
        if m.entity_id != entity_id or m.exposure_status != "COMPUTED" or m.rolling_beta is None:
            continue
        if not isfinite(m.rolling_beta):
            continue
        m_asof = ensure_utc(m.as_of_utc)
        m_vf = ensure_utc(m.valid_from)
        m_vt = ensure_utc(m.valid_to)
        if not (m_asof <= pred_as_of and m_vf <= pred_as_of < m_vt):
            continue
        bucket = _classify_macro_bucket(m.factor_code)
        if bucket is None:
            continue
        prev_m = best_macro.get(bucket)
        if prev_m is None or (m_asof, m.window_sessions, m_vf) > (
            ensure_utc(prev_m.as_of_utc),
            prev_m.window_sessions,
            ensure_utc(prev_m.valid_from),
        ):
            best_macro[bucket] = m

    macro_betas: dict[str, float] = {}
    missing_macro_cnt = 0
    for bucket in ("vix", "rates", "mkt", "brent", "usdinr"):
        chosen_m = best_macro.get(bucket)
        if chosen_m is not None and chosen_m.rolling_beta is not None:
            macro_betas[bucket] = float(chosen_m.rolling_beta)
            m_ts = max(ensure_utc(chosen_m.as_of_utc), ensure_utc(chosen_m.valid_from))
            if m_ts > max_source_ts:
                max_source_ts = m_ts
            sources.append(
                FeatureSourceRecord(
                    table_name="macro_rolling_exposures",
                    record_id=str(chosen_m.exposure_id),
                    available_at_utc=m_ts,
                    source_published_at_utc=m_ts,
                    feature_names=(f"macro_beta_{bucket}",),
                )
            )
        else:
            macro_betas[bucket] = float("nan")
            missing_macro_cnt += 1

    active_hyps: list[Step3HypothesisInput] = []
    us_geo_share: float = 0.0
    for h in macro_hypotheses:
        if h.entity_id != entity_id:
            continue
        h_pub = ensure_utc(h.evidence_published_at_utc)
        h_vf = ensure_utc(h.valid_from)
        h_vt = ensure_utc(h.valid_to)
        if h_pub <= pred_as_of and h_vf <= pred_as_of < h_vt:
            active_hyps.append(h)
            h_ts = max(h_pub, h_vf)
            if h_ts > max_source_ts:
                max_source_ts = h_ts
            if h.factor_code == "US_REVENUE_GEO_SHARE" and h.revenue_share_pct is not None:
                us_geo_share = max(us_geo_share, float(h.revenue_share_pct) / 100.0)
            sources.append(
                FeatureSourceRecord(
                    table_name="entity_macro_exposure",
                    record_id=str(h.exposure_id),
                    available_at_utc=h_ts,
                    source_published_at_utc=h_pub,
                    feature_names=("has_confirmed_macro_exposure", "us_rev_geo_share_pct"),
                )
            )

    y_true: float | None = None
    if market_car_t5 is not None and isfinite(market_car_t5) and result_status == "COMPLETE":
        y_true = float(market_car_t5) if target_name == "T5_MARKET_CAR" else (1.0 if market_car_t5 > 0.0 else 0.0)

    feat_dict: dict[str, float] = {
        "trailing_ret_20d": trailing_ret_20d,
        "trailing_ret_5d": trailing_ret_5d,
        "trailing_vol_20d": trailing_vol_20d,
        "trailing_price_missing": trailing_price_missing,
        "is_us_market": 1.0 if market == "US" else 0.0,
        "is_periodic_10k_10q": 1.0 if _is_periodic_filing(filing_type) else 0.0,
        "is_current_8k_or_corp_ann": 1.0 if _is_current_event_filing(filing_type) else 0.0,
        "is_insider_form4": 1.0 if _is_insider_filing(filing_type) else 0.0,
        "entity_prior_event_count_90d": entity_prior_event_count_90d,
        "prior_flag_count": prior_flag_count,
        "prior_high_crit_flags": prior_high_crit_flags,
        "prior_critical_flags": prior_critical_flags,
        "prior_auditor_flags": prior_auditor_flags,
        "prior_restatement_flags": prior_restatement_flags,
        "prior_pledge_insider_flags": prior_pledge_insider_flags,
        "has_active_forensic_flag": has_active_forensic_flag,
        "latest_flag_severity_score": latest_flag_severity_score,
        "macro_beta_vix": macro_betas["vix"],
        "macro_beta_rates": macro_betas["rates"],
        "macro_beta_mkt": macro_betas["mkt"],
        "macro_beta_brent": macro_betas["brent"],
        "macro_beta_usdinr": macro_betas["usdinr"],
        "macro_beta_missing_count": float(missing_macro_cnt),
        "has_confirmed_macro_exposure": 1.0 if active_hyps else 0.0,
        "us_rev_geo_share_pct": us_geo_share,
    }

    return Step3EventSample(
        event_id=event_id,
        entity_id=entity_id,
        market=market,
        exchange=exchange,
        filing_type=filing_type,
        benchmark_id=benchmark_id,
        prediction_as_of_utc=pred_as_of,
        event_start_utc=pred_as_of,
        event_anchor_date=event_anchor_date,
        label_window_start_utc=label_window_start_utc,
        label_window_end_utc=label_window_end_utc,
        label_available_at_utc=label_available_at_utc,
        feature_as_of_utc=max_source_ts,
        horizon_days=horizon_days,
        target_name=target_name,
        market_car_t5=float(market_car_t5) if market_car_t5 is not None else None,
        y_true=y_true,
        result_status=result_status,
        corporate_action_in_window=corporate_action_in_window,
        missing_price_data=missing_price_data,
        missing_benchmark_data=missing_benchmark_data,
        features=feat_dict,
        feature_sources=sources,
    )


def get_feature_registry_dicts(feature_names: Sequence[str] | None = None) -> list[dict[str, Any]]:
    specs = (
        STEP3_FEATURE_REGISTRY
        if feature_names is None
        else [FEATURE_SPEC_BY_NAME[name] for name in feature_names if name in FEATURE_SPEC_BY_NAME]
    )
    return [s.model_dump() for s in specs]


def load_step3_feature_dataset(
    session: Session,
    *,
    horizon_days: int = 5,
    target_name: ValidationTargetName = "T5_MARKET_CAR",
    market: Literal["US", "IN"] | None = None,
    calculation_version: str | None = None,
    include_incomplete: bool = False,
) -> list[Step3EventSample]:
    conds: list[Any] = [EventStudyResultRecord.horizon_days == horizon_days]
    if not include_incomplete:
        conds.append(EventStudyResultRecord.result_status == "COMPLETE")
    if market is not None:
        conds.append(Filing.market == market)
    if calculation_version is not None:
        conds.append(EventStudyResultRecord.calculation_version == calculation_version)

    joined = session.execute(
        select(EventStudyResultRecord, Filing)
        .join(Filing, EventStudyResultRecord.event_id == Filing.filing_id)
        .where(and_(*conds))
        .order_by(
            EventStudyResultRecord.event_anchor_utc.asc(),
            EventStudyResultRecord.event_id.asc(),
            EventStudyResultRecord.calculated_at.desc(),
        )
    ).all()

    dedup: dict[UUID, tuple[EventStudyResultRecord, Filing]] = {}
    for res_rec, fl_rec in joined:
        if res_rec.event_id not in dedup:
            dedup[res_rec.event_id] = (res_rec, fl_rec)
    if not dedup:
        return []

    ordered = sorted(
        dedup.values(),
        key=lambda item: (ensure_utc(item[0].event_anchor_utc), item[0].event_id),
    )
    entity_ids = sorted({fl.entity_id for _, fl in ordered})
    exchanges = sorted({fl.exchange for _, fl in ordered})

    cal_rows = session.execute(
        select(ExchangeCalendar.exchange, ExchangeCalendar.session_date, ExchangeCalendar.session_close_utc)
        .where(
            and_(
                ExchangeCalendar.exchange.in_(exchanges),
                ExchangeCalendar.is_trading_day.is_(True),
            )
        )
        .order_by(ExchangeCalendar.session_date.asc())
    ).all()
    sessions_by_exch: dict[str, list[tuple[date, datetime]]] = defaultdict(list)
    for ex, sd, cl in cal_rows:
        sessions_by_exch[ex].append((sd, ensure_utc(cl)))

    all_filings = (
        session.execute(
            select(Filing).where(Filing.entity_id.in_(entity_ids)).order_by(Filing.published_at_utc.asc())
        )
        .scalars()
        .all()
    )
    prior_by_entity: dict[UUID, list[Step3PriorFilingInput]] = defaultdict(list)
    for f in all_filings:
        prior_by_entity[f.entity_id].append(
            Step3PriorFilingInput(
                filing_id=f.filing_id,
                entity_id=f.entity_id,
                filing_type=f.filing_type,
                published_at_utc=ensure_utc(f.published_at_utc),
            )
        )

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
    flags_by_entity: dict[UUID, list[Step3FlagInput]] = defaultdict(list)
    for fl in flag_rows:
        flags_by_entity[fl.entity_id].append(
            Step3FlagInput(
                flag_id=fl.flag_id,
                entity_id=fl.entity_id,
                category=fl.category,
                severity=fl.severity,
                severity_score=float(fl.severity_score),
                detection_status=fl.detection_status,
                next_exec_session_open_utc=ensure_utc(fl.next_exec_session_open_utc),
                published_at_utc=ensure_utc(fl.published_at_utc),
                source_record_id=fl.source_record_id,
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
    prices_by_entity: dict[UUID, list[Step3PriceInput]] = defaultdict(list)
    for p in price_rows:
        prices_by_entity[p.entity_id].append(
            Step3PriceInput(
                entity_id=p.entity_id,
                exchange=p.exchange,
                trade_date=p.trade_date,
                timestamp_utc=ensure_utc(p.timestamp),
                adjustment_method=p.adjustment_method,
                close=float(p.close) if p.close is not None else None,
                adjusted_close=float(p.adjusted_close) if p.adjusted_close is not None else None,
                is_missing=bool(p.is_missing),
                source_record_id=p.source_record_id,
            )
        )

    roll_rows = (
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
    roll_by_entity: dict[UUID, list[Step3RollingMacroInput]] = defaultdict(list)
    for m in roll_rows:
        roll_by_entity[m.entity_id].append(
            Step3RollingMacroInput(
                exposure_id=m.exposure_id,
                entity_id=m.entity_id,
                factor_code=m.factor_code or m.factor_id,
                window_sessions=m.window_sessions,
                as_of_utc=ensure_utc(m.as_of_utc),
                valid_from=ensure_utc(m.valid_from),
                valid_to=ensure_utc(m.valid_to),
                rolling_beta=float(m.rolling_beta) if m.rolling_beta is not None else None,
                exposure_status=m.exposure_status,
            )
        )

    hyp_rows = (
        session.execute(select(EntityMacroExposure).where(EntityMacroExposure.entity_id.in_(entity_ids)))
        .scalars()
        .all()
    )
    hyp_by_entity: dict[UUID, list[Step3HypothesisInput]] = defaultdict(list)
    for h in hyp_rows:
        hyp_by_entity[h.entity_id].append(
            Step3HypothesisInput(
                exposure_id=h.exposure_id,
                entity_id=h.entity_id,
                factor_code=h.factor_code,
                valid_from=ensure_utc(h.valid_from),
                valid_to=ensure_utc(h.valid_to),
                evidence_published_at_utc=ensure_utc(h.evidence_published_at_utc),
                revenue_share_pct=float(h.revenue_share_pct) if h.revenue_share_pct is not None else None,
                hypothesis_status=h.hypothesis_status,
            )
        )

    samples: list[Step3EventSample] = []
    for res_rec, fl_rec in ordered:
        anchor_utc = ensure_utc(res_rec.event_anchor_utc)
        tz_name = ALLOWED_EXCHANGE_TIMEZONES.get(fl_rec.exchange, "UTC")
        anchor_date = (
            fl_rec.next_exec_session_date
            if fl_rec.next_exec_session_date is not None
            else anchor_utc.astimezone(ZoneInfo(tz_name)).date()
        )
        lw_start, lw_end, lbl_avail = compute_label_window_utc(
            anchor_date,
            anchor_utc,
            horizon_days,
            sessions_by_exch.get(fl_rec.exchange, ()),
        )
        mkt: Literal["US", "IN"] = "US" if fl_rec.market == "US" else "IN"
        sample = compute_step3_event_sample(
            event_id=res_rec.event_id,
            entity_id=res_rec.entity_id,
            market=mkt,
            exchange=res_rec.exchange,
            filing_type=fl_rec.filing_type,
            benchmark_id=res_rec.benchmark_id,
            published_at_utc=ensure_utc(fl_rec.published_at_utc),
            event_anchor_utc=anchor_utc,
            event_anchor_date=anchor_date,
            label_window_start_utc=lw_start,
            label_window_end_utc=lw_end,
            label_available_at_utc=lbl_avail,
            horizon_days=horizon_days,
            target_name=target_name,
            market_car_t5=float(res_rec.market_car) if res_rec.market_car is not None else None,
            result_status=res_rec.result_status,
            corporate_action_in_window=bool(res_rec.corporate_action_in_window),
            missing_price_data=bool(res_rec.missing_price_data),
            missing_benchmark_data=bool(res_rec.missing_benchmark_data),
            prices=prices_by_entity.get(res_rec.entity_id, ()),
            flags=flags_by_entity.get(res_rec.entity_id, ()),
            rolling_macros=roll_by_entity.get(res_rec.entity_id, ()),
            macro_hypotheses=hyp_by_entity.get(res_rec.entity_id, ()),
            prior_filings=prior_by_entity.get(res_rec.entity_id, ()),
        )
        samples.append(sample)
    return samples
