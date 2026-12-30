import hashlib
import json
import math
from collections.abc import Sequence
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict
from sqlalchemy import and_, select
from sqlalchemy.orm import Session

from macro.exposure_service import query_exposures_as_of
from macro.factor_ingestion import query_observations_as_of
from macro.factor_registry import STEP2_MACRO_FACTOR_CATALOG, MacroFactorSpec, get_factor_spec
from macro.statistics import (
    HypothesisStatus,
    StatisticalValidationResult,
    ValidationPolicy,
    apply_benjamini_hochberg_fdr,
    evaluate_exposure_statistics,
)
from pit_research.db.models import (
    Entity,
    EntityMacroExposure,
    EodPrice,
    ExchangeCalendar,
    MacroRollingExposure,
    SecurityIdentifier,
)
from pit_research.db.temporal import OPEN_ENDED_VALID_TO, ensure_utc

STEP2_ROLLING_CALC_VERSION = "step2_rolling_v1.0.0"


class RollingEvaluationRecord(BaseModel):
    model_config = ConfigDict(frozen=True)

    entity_id: UUID
    historical_ticker: str
    factor_code: str
    exchange: str
    as_of_utc: datetime
    valid_from: datetime
    valid_to: datetime
    window_sessions: int
    corr_60: float | None = None
    corr_252: float | None = None
    rolling_beta: float | None = None
    p_value: float | None = None
    newey_west_p: float | None = None
    fdr_q_value: float | None = None
    sample_size: int
    hypothesis_status: HypothesisStatus
    expected_sign: int
    hypothesis_id: UUID | None = None
    input_window_hash: str
    lineage: dict[str, Any]


def resolve_identifier_at(
    session: Session,
    entity_id: UUID,
    as_of_utc: datetime,
) -> tuple[str, str]:
    cutoff = ensure_utc(as_of_utc)
    rows = list(
        session.execute(
            select(SecurityIdentifier)
            .where(
                and_(
                    SecurityIdentifier.entity_id == entity_id,
                    SecurityIdentifier.valid_from <= cutoff,
                )
            )
            .order_by(SecurityIdentifier.valid_from.desc())
        )
        .scalars()
        .all()
    )
    for row in rows:
        vt = ensure_utc(row.valid_to) if row.valid_to is not None else OPEN_ENDED_VALID_TO
        if row.ticker and row.valid_from <= cutoff and cutoff < vt:
            return row.ticker, row.exchange
    if rows and rows[0].ticker:
        return rows[0].ticker, rows[0].exchange
    return str(entity_id)[:8], "XNYS"


def transform_factor_series(
    obs_pairs: Sequence[tuple[date, Decimal | None, datetime]],
    transformation_method: str,
) -> list[tuple[date, float, datetime]]:
    valid = [(d, float(v), pub) for d, v, pub in obs_pairs if v is not None]
    if len(valid) < 2 and transformation_method != "LEVEL":
        return []
    out: list[tuple[date, float, datetime]] = []
    if transformation_method == "LEVEL":
        for d, val, pub in valid:
            if math.isfinite(val):
                out.append((d, val, pub))
        return out

    for idx in range(1, len(valid)):
        prev_d, prev_v, _ = valid[idx - 1]
        curr_d, curr_v, curr_pub = valid[idx]
        if curr_d <= prev_d:
            continue
        if transformation_method in ("SIMPLE_RETURN", "PCT_CHANGE"):
            if prev_v == 0:
                continue
            x = (curr_v - prev_v) / abs(prev_v)
        elif transformation_method == "LOG_RETURN":
            if prev_v <= 0 or curr_v <= 0:
                continue
            x = math.log(curr_v / prev_v)
        elif transformation_method == "FIRST_DIFF":
            x = curr_v - prev_v
        else:
            x = curr_v
        if math.isfinite(x):
            out.append((curr_d, float(x), curr_pub))
    return out


def load_pit_equity_returns(
    session: Session,
    entity_id: UUID,
    exchange: str,
    as_of_utc: datetime,
) -> list[tuple[date, float, datetime]]:
    cutoff = ensure_utc(as_of_utc)
    rows = list(
        session.execute(
            select(EodPrice)
            .where(
                and_(
                    EodPrice.entity_id == entity_id,
                    EodPrice.exchange == exchange,
                    EodPrice.timestamp <= cutoff,
                    EodPrice.is_missing.is_(False),
                )
            )
            .order_by(EodPrice.trade_date.asc())
        )
        .scalars()
        .all()
    )
    adj_px: dict[date, tuple[float, datetime]] = {}
    raw_px: dict[date, tuple[float, datetime]] = {}
    for r in rows:
        ts = ensure_utc(r.timestamp)
        if r.adjustment_method == "SPLIT_AND_DIVIDEND_TOTAL_RETURN":
            px = r.adjusted_close if r.adjusted_close is not None else r.close
            if px is not None and px > 0:
                adj_px[r.trade_date] = (float(px), ts)
        elif r.adjustment_method == "RAW_UNADJUSTED" and r.close is not None and r.close > 0:
            raw_px[r.trade_date] = (float(r.close), ts)

    cal_dates = set(
        session.execute(
            select(ExchangeCalendar.session_date).where(
                and_(
                    ExchangeCalendar.exchange == exchange,
                    ExchangeCalendar.is_trading_day.is_(True),
                    ExchangeCalendar.session_open_utc <= cutoff,
                )
            )
        )
        .scalars()
        .all()
    )

    dates = sorted((set(adj_px) | set(raw_px)) & (cal_dates if cal_dates else (set(adj_px) | set(raw_px))))
    if len(dates) < 2:
        return []

    returns: list[tuple[date, float, datetime]] = []
    for i in range(1, len(dates)):
        d_prev, d_curr = dates[i - 1], dates[i]
        if d_prev in adj_px and d_curr in adj_px:
            p0, _ = adj_px[d_prev]
            p1, ts1 = adj_px[d_curr]
        elif d_prev in raw_px and d_curr in raw_px:
            p0, _ = raw_px[d_prev]
            p1, ts1 = raw_px[d_curr]
        else:
            continue
        ret = (p1 - p0) / p0
        if math.isfinite(ret):
            returns.append((d_curr, float(ret), ts1))
    return returns


def align_and_compute_windows(
    equity_returns: Sequence[tuple[date, float, datetime]],
    factor_transformed: Sequence[tuple[date, float, datetime]],
    *,
    as_of_utc: datetime,
    expected_sign: int = 0,
    policy: ValidationPolicy | None = None,
) -> tuple[StatisticalValidationResult, StatisticalValidationResult, StatisticalValidationResult, str, dict[str, Any]]:
    cutoff = ensure_utc(as_of_utc)
    cfg_60 = (policy or ValidationPolicy()).model_copy(
        update={"min_observations": min(60, (policy or ValidationPolicy()).min_observations)}
    )
    cfg_252 = (policy or ValidationPolicy()).model_copy(update={"min_observations": 252})

    fac_by_date: dict[date, tuple[float, datetime]] = {}
    for d, val, pub in factor_transformed:
        pub_utc = ensure_utc(pub)
        if pub_utc <= cutoff:
            fac_by_date[d] = (val, pub_utc)

    aligned: list[tuple[date, float, float, datetime, datetime]] = []
    for d, stock_r, stock_ts in equity_returns:
        s_ts = ensure_utc(stock_ts)
        if s_ts > cutoff:
            continue
        fac_item = fac_by_date.get(d)
        if fac_item is None:
            continue
        f_val, f_pub = fac_item
        aligned.append((d, stock_r, f_val, s_ts, f_pub))

    tail_252 = aligned[-252:]
    tail_60 = aligned[-60:]

    res_60 = evaluate_exposure_statistics(
        [a[1] for a in tail_60],
        [a[2] for a in tail_60],
        expected_sign=expected_sign,
        policy=cfg_60,
    )
    res_252 = evaluate_exposure_statistics(
        [a[1] for a in tail_252],
        [a[2] for a in tail_252],
        expected_sign=expected_sign,
        policy=cfg_252,
    )

    primary = res_252 if res_252.hypothesis_status != "INSUFFICIENT_DATA" else res_60

    hash_payload = {
        "as_of_utc": cutoff.isoformat(),
        "aligned_count": len(tail_252),
        "first_date": tail_252[0][0].isoformat() if tail_252 else None,
        "last_date": tail_252[-1][0].isoformat() if tail_252 else None,
        "corr_60": res_60.rolling_corr,
        "corr_252": res_252.rolling_corr,
    }
    input_hash = hashlib.sha256(json.dumps(hash_payload, sort_keys=True).encode("utf-8")).hexdigest()
    lineage = {
        "as_of_utc": cutoff.isoformat(),
        "aligned_total": len(aligned),
        "window_60_n": res_60.sample_size,
        "window_252_n": res_252.sample_size,
        "max_stock_ts_utc": max((a[3] for a in tail_252), default=cutoff).isoformat(),
        "max_factor_published_at_utc": max((a[4] for a in tail_252), default=cutoff).isoformat(),
    }
    return primary, res_60, res_252, input_hash, lineage


class RollingExposureEngine:
    def __init__(
        self,
        *,
        policy: ValidationPolicy | None = None,
        calculation_version: str = STEP2_ROLLING_CALC_VERSION,
    ) -> None:
        self.policy = policy or ValidationPolicy(min_observations=60, refute_min_observations=60)
        self.calculation_version = calculation_version

    def evaluate_entity_factors(
        self,
        session: Session,
        *,
        entity_id: UUID,
        as_of_utc: datetime | None = None,
        factor_codes: Sequence[str] | None = None,
    ) -> list[RollingEvaluationRecord]:
        cutoff = ensure_utc(as_of_utc) if as_of_utc is not None else datetime.now(UTC)
        hist_ticker, exchange = resolve_identifier_at(session, entity_id, cutoff)
        eq_returns = load_pit_equity_returns(session, entity_id, exchange, cutoff)

        hyps = query_exposures_as_of(session, as_of_utc=cutoff, entity_id=entity_id)
        hyp_by_code: dict[str, EntityMacroExposure] = {h.factor_code: h for h in hyps}

        specs: list[MacroFactorSpec]
        if factor_codes is not None:
            specs = [get_factor_spec(code) for code in factor_codes]
        elif hyps:
            bench_code = "SP500_INDEX" if exchange in ("XNYS", "XNAS") else "NIFTY50_INDEX"
            codes_to_eval = sorted(
                {h.factor_code for h in hyps} | {bench_code, "BRENT_CRUDE", "USD_INR", "US_10Y_YIELD"}
            )
            specs = []
            for code in codes_to_eval:
                try:
                    specs.append(get_factor_spec(code))
                except KeyError:
                    continue
        else:
            specs = [
                spec
                for spec in STEP2_MACRO_FACTOR_CATALOG
                if spec.frequency == "DAILY" and spec.transformation_method != "LEVEL"
            ]

        raw_stats: list[StatisticalValidationResult] = []
        raw_signs: list[int] = []
        meta_rows: list[
            tuple[
                MacroFactorSpec,
                StatisticalValidationResult,
                StatisticalValidationResult,
                str,
                dict[str, Any],
                EntityMacroExposure | None,
            ]
        ] = []

        for spec in specs:
            if spec.transformation_method == "LEVEL":
                continue
            obs_rows = query_observations_as_of(session, spec.factor_code, cutoff)
            obs_pairs = [
                (
                    r.observation_date,
                    r.observation_value if r.observation_value is not None else r.value,
                    ensure_utc(r.source_published_at_utc),
                )
                for r in obs_rows
                if not r.is_missing
            ]
            transformed = transform_factor_series(obs_pairs, spec.transformation_method)
            hyp = hyp_by_code.get(spec.factor_code)
            exp_sign = int(hyp.expected_sign) if hyp is not None else 0

            primary, res_60, res_252, win_hash, lineage = align_and_compute_windows(
                eq_returns,
                transformed,
                as_of_utc=cutoff,
                expected_sign=exp_sign,
                policy=self.policy,
            )
            raw_stats.append(primary)
            raw_signs.append(exp_sign)
            meta_rows.append((spec, res_60, res_252, win_hash, lineage, hyp))

        fdr_adjusted = apply_benjamini_hochberg_fdr(raw_stats, expected_signs=raw_signs, policy=self.policy)
        records: list[RollingEvaluationRecord] = []
        for (spec, res_60, res_252, win_hash, lineage, hyp), adj in zip(meta_rows, fdr_adjusted, strict=True):
            eff_window = 252 if res_252.hypothesis_status != "INSUFFICIENT_DATA" else 60
            records.append(
                RollingEvaluationRecord(
                    entity_id=entity_id,
                    historical_ticker=hist_ticker,
                    factor_code=spec.factor_code,
                    exchange=exchange,
                    as_of_utc=cutoff,
                    valid_from=cutoff,
                    valid_to=OPEN_ENDED_VALID_TO,
                    window_sessions=eff_window,
                    corr_60=res_60.rolling_corr,
                    corr_252=res_252.rolling_corr,
                    rolling_beta=adj.rolling_beta,
                    p_value=adj.p_value,
                    newey_west_p=adj.newey_west_p,
                    fdr_q_value=adj.fdr_q_value,
                    sample_size=adj.sample_size,
                    hypothesis_status=adj.hypothesis_status,
                    expected_sign=int(hyp.expected_sign) if hyp is not None else 0,
                    hypothesis_id=hyp.exposure_id if hyp is not None else None,
                    input_window_hash=win_hash,
                    lineage={
                        **lineage,
                        "diagnostic_reason": adj.diagnostic_reason,
                        "spec_transform": spec.transformation_method,
                    },
                )
            )
        return records

    def persist_evaluations(
        self,
        session: Session,
        records: Sequence[RollingEvaluationRecord],
    ) -> int:
        if not records:
            return 0
        persisted = 0
        for rec in records:
            existing_rows = list(
                session.execute(
                    select(MacroRollingExposure)
                    .where(
                        and_(
                            MacroRollingExposure.entity_id == rec.entity_id,
                            MacroRollingExposure.factor_id == rec.factor_code,
                            MacroRollingExposure.window_sessions == rec.window_sessions,
                            MacroRollingExposure.calculation_version == self.calculation_version,
                        )
                    )
                    .order_by(MacroRollingExposure.valid_from.asc())
                )
                .scalars()
                .all()
            )
            later_rows = [r for r in existing_rows if ensure_utc(r.valid_from) > rec.valid_from]
            upper_bound = ensure_utc(later_rows[0].valid_from) if later_rows else OPEN_ENDED_VALID_TO
            eff_vt = min(rec.valid_to, upper_bound)

            matched_same = False
            for row in existing_rows:
                rvf = ensure_utc(row.valid_from)
                rvt = ensure_utc(row.valid_to)
                if rvf == rec.valid_from:
                    row.valid_to = eff_vt
                    row.as_of_date = rec.as_of_utc.date()
                    row.as_of_utc = rec.as_of_utc
                    row.sample_size = rec.sample_size
                    row.rolling_corr = rec.corr_60 if rec.corr_252 is None else rec.corr_252
                    row.rolling_corr_60 = rec.corr_60
                    row.rolling_corr_252 = rec.corr_252
                    row.rolling_beta = rec.rolling_beta
                    row.p_value = rec.p_value
                    row.newey_west_p = rec.newey_west_p
                    row.fdr_q_value = rec.fdr_q_value
                    row.is_significant_5pct = bool(rec.newey_west_p is not None and rec.newey_west_p < 0.05)
                    row.exposure_status = (
                        "INSUFFICIENT_HISTORY" if rec.hypothesis_status == "INSUFFICIENT_DATA" else "COMPUTED"
                    )
                    row.hypothesis_status = rec.hypothesis_status
                    row.hypothesis_id = rec.hypothesis_id
                    row.factor_code = rec.factor_code
                    row.lineage_json = rec.lineage
                    row.input_window_hash = rec.input_window_hash
                    row.policy_details_json = {
                        "expected_sign": rec.expected_sign,
                        "hypothesis_status": rec.hypothesis_status,
                        "fdr_q_value": rec.fdr_q_value,
                    }
                    matched_same = True
                    break
                if rvf < rec.valid_from < rvt:
                    row.valid_to = rec.valid_from
            session.flush()

            if not matched_same:
                session.add(
                    MacroRollingExposure(
                        exposure_id=uuid4(),
                        hypothesis_id=rec.hypothesis_id,
                        entity_id=rec.entity_id,
                        factor_id=rec.factor_code,
                        factor_code=rec.factor_code,
                        exchange=rec.exchange,
                        window_sessions=rec.window_sessions,
                        as_of_date=rec.as_of_utc.date(),
                        as_of_utc=rec.as_of_utc,
                        valid_from=rec.valid_from,
                        valid_to=eff_vt,
                        sample_size=rec.sample_size,
                        rolling_corr=rec.corr_60 if rec.corr_252 is None else rec.corr_252,
                        rolling_corr_60=rec.corr_60,
                        rolling_corr_252=rec.corr_252,
                        rolling_beta=rec.rolling_beta,
                        p_value=rec.p_value,
                        newey_west_p=rec.newey_west_p,
                        fdr_q_value=rec.fdr_q_value,
                        is_significant_5pct=bool(rec.newey_west_p is not None and rec.newey_west_p < 0.05),
                        exposure_status=(
                            "INSUFFICIENT_HISTORY" if rec.hypothesis_status == "INSUFFICIENT_DATA" else "COMPUTED"
                        ),
                        hypothesis_status=rec.hypothesis_status,
                        calculation_version=self.calculation_version,
                        computed_at_utc=datetime.now(UTC),
                        lineage_json=rec.lineage,
                        policy_details_json={
                            "expected_sign": rec.expected_sign,
                            "hypothesis_status": rec.hypothesis_status,
                            "fdr_q_value": rec.fdr_q_value,
                        },
                        input_window_hash=rec.input_window_hash,
                    )
                )
            if rec.hypothesis_id is not None:
                hyp_row = session.get(EntityMacroExposure, rec.hypothesis_id)
                if hyp_row is not None:
                    hyp_row.hypothesis_status = rec.hypothesis_status
            persisted += 1
        session.flush()
        return persisted

    def run_all_entities(
        self,
        session: Session,
        *,
        as_of_utc: datetime | None = None,
    ) -> dict[str, Any]:
        cutoff = ensure_utc(as_of_utc) if as_of_utc is not None else datetime.now(UTC)
        entities = list(
            session.execute(select(Entity).where(Entity.entity_type == "EQUITY").order_by(Entity.legal_name.asc()))
            .scalars()
            .all()
        )
        total_records = 0
        by_status: dict[str, int] = {}
        for ent in entities:
            recs = self.evaluate_entity_factors(session, entity_id=ent.entity_id, as_of_utc=cutoff)
            total_records += self.persist_evaluations(session, recs)
            for r in recs:
                by_status[r.hypothesis_status] = by_status.get(r.hypothesis_status, 0) + 1
        return {
            "as_of_utc": cutoff.isoformat(),
            "entities_evaluated": len(entities),
            "evaluations_persisted": total_records,
            "by_hypothesis_status": by_status,
            "calculation_version": self.calculation_version,
        }
