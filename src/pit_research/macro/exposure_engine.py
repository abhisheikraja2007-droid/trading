import math
from collections.abc import Sequence
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any
from uuid import UUID

import numpy as np
from numpy.typing import NDArray
from scipy.stats import t as student_t
from sqlalchemy import and_, select
from sqlalchemy.orm import Session

from pit_research.config import get_settings
from pit_research.db.models import (
    Entity,
    EntityMetadataHistory,
    EodPrice,
    ExchangeCalendar,
    MacroFactorObservation,
    MacroFactorSeries,
    MacroRollingExposure,
    SecurityIdentifier,
)
from pit_research.db.temporal import (
    ALLOWED_EXCHANGE_TIMEZONES,
    OPEN_ENDED_VALID_TO,
    ensure_utc,
    normalize_to_utc,
)
from pit_research.ingestion.base import RawPayloadStore
from pit_research.macro.providers import (
    DEFAULT_MACRO_PROCESSING_VERSION,
    FredPublicCsvAdapter,
    YahooMacroAdapter,
    get_default_macro_factors,
)
from pit_research.phase2.contracts import (
    ExposureStatus,
    MacroExposureRecord,
    MacroFactorDefinition,
    MacroObservationCandidate,
)
from pit_research.phase2.repositories import (
    upsert_entity_macro_exposures,
    upsert_macro_observations,
    upsert_macro_series,
)

DEFAULT_EXPOSURE_CALCULATION_VERSION = "phase2_macro_exp_v1.0.0"

EquityReturnPoint = tuple[date, datetime, float, str]
MacroObsPoint = tuple[date, datetime, float | None, bool]
OlsExposureTuple = tuple[
    float | None,
    float | None,
    float | None,
    float | None,
    float | None,
    float | None,
    bool | None,
    ExposureStatus,
]


def compute_rolling_ols_exposure(
    stock_returns: Sequence[float] | NDArray[np.float64],
    factor_returns: Sequence[float] | NDArray[np.float64],
    min_obs: int = 20,
) -> OlsExposureTuple:
    if len(stock_returns) != len(factor_returns):
        raise ValueError("stock_returns and factor_returns must have identical length.")

    y_raw = np.asarray(stock_returns, dtype=np.float64)
    x_raw = np.asarray(factor_returns, dtype=np.float64)
    valid_mask = np.isfinite(y_raw) & np.isfinite(x_raw)
    y = y_raw[valid_mask]
    x = x_raw[valid_mask]
    n = int(y.shape[0])

    effective_min = max(min_obs, 3)
    if n < effective_min:
        return None, None, None, None, None, None, None, "INSUFFICIENT_HISTORY"

    x_mean = float(np.mean(x))
    y_mean = float(np.mean(y))
    dx = x - x_mean
    dy = y - y_mean
    s_xx = float(np.dot(dx, dx))
    s_yy = float(np.dot(dy, dy))
    s_xy = float(np.dot(dx, dy))

    if s_xx <= 1e-18:
        return None, None, None, None, None, None, None, "INSUFFICIENT_HISTORY"

    beta = s_xy / s_xx
    alpha = y_mean - beta * x_mean
    residuals = y - (alpha + beta * x)
    sse = float(np.dot(residuals, residuals))
    dof = n - 2
    beta_se = math.sqrt(max(0.0, sse / dof) / s_xx)

    if s_yy <= 1e-18:
        return 0.0, 0.0, 0.0, 0.0, 1.0, 0.0, False, "COMPUTED"

    corr = max(-1.0, min(1.0, s_xy / math.sqrt(s_xx * s_yy)))
    r_squared = max(0.0, min(1.0, 1.0 - (sse / s_yy)))

    if beta_se <= 1e-18:
        t_stat = 0.0 if abs(beta) <= 1e-18 else math.copysign(1e12, beta)
        p_value = 1.0 if abs(beta) <= 1e-18 else 0.0
    else:
        t_stat = beta / beta_se
        p_value = float(2.0 * student_t.sf(abs(t_stat), df=dof))

    is_significant_5pct = p_value < 0.05
    return corr, beta, beta_se, t_stat, p_value, r_squared, is_significant_5pct, "COMPUTED"


def build_exposure_intervals(
    snapshots: Sequence[tuple[date, datetime]],
) -> list[tuple[date, datetime, datetime, datetime]]:
    unique_by_utc: dict[datetime, date] = {}
    for snap_date, snap_utc in snapshots:
        ts = ensure_utc(snap_utc)
        unique_by_utc[ts] = snap_date
    ordered = sorted((snap_date, ts) for ts, snap_date in unique_by_utc.items())
    intervals: list[tuple[date, datetime, datetime, datetime]] = []
    for idx, (snap_date, snap_utc) in enumerate(ordered):
        valid_to = ordered[idx + 1][1] if idx + 1 < len(ordered) else OPEN_ENDED_VALID_TO
        if valid_to <= snap_utc:
            raise ValueError(f"Invalid exposure interval [{snap_utc.isoformat()}, {valid_to.isoformat()}).")
        intervals.append((snap_date, snap_utc, snap_utc, valid_to))
    return intervals


def _default_exchange_close_utc(snap_date: date, exchange: str) -> datetime:
    tz_name = ALLOWED_EXCHANGE_TIMEZONES.get(exchange, "America/New_York")
    close_hour, close_minute = (15, 30) if exchange in {"XNSE", "XBOM"} else (16, 0)
    return normalize_to_utc(
        datetime(snap_date.year, snap_date.month, snap_date.day, close_hour, close_minute),
        tz_name,
    )


class RollingMacroExposureEngine:
    compute_rolling_ols_exposure = staticmethod(compute_rolling_ols_exposure)

    def __init__(
        self,
        payload_store: RawPayloadStore | None = None,
        processing_version: str = DEFAULT_MACRO_PROCESSING_VERSION,
        calculation_version: str = DEFAULT_EXPOSURE_CALCULATION_VERSION,
        fred_api_key: str | None = None,
        raw_payload_dir: Path | None = None,
    ) -> None:
        settings = get_settings()
        self.payload_store = payload_store or RawPayloadStore(raw_payload_dir or settings.raw_payload_dir)
        self.processing_version = processing_version
        self.calculation_version = calculation_version
        self.yahoo_adapter = YahooMacroAdapter(
            payload_store=self.payload_store,
            processing_version=processing_version,
        )
        self.fred_adapter = FredPublicCsvAdapter(
            payload_store=self.payload_store,
            processing_version=processing_version,
            fred_api_key=fred_api_key,
            timeout_seconds=settings.http_timeout_seconds,
        )

    def sync_macro_factors(
        self,
        session: Session,
        lookback_days: int = 730,
        factors: Sequence[MacroFactorDefinition] | None = None,
        end_date: date | None = None,
    ) -> dict[str, Any]:
        target_factors = list(factors or get_default_macro_factors())
        upsert_macro_series(session, target_factors)
        session.flush()

        target_end = end_date or datetime.now(UTC).date()
        target_start = date.fromordinal(target_end.toordinal() - max(1, lookback_days))

        observations_upserted = 0
        factors_succeeded = 0
        factors_failed = 0
        issues: list[str] = []

        for factor in target_factors:
            if factor.source_provider == self.yahoo_adapter.provider_name:
                obs_list, factor_issues = self.yahoo_adapter.fetch_series(factor, target_start, target_end)
            elif factor.source_provider == self.fred_adapter.provider_name:
                obs_list, factor_issues = self.fred_adapter.fetch_series(factor, target_start, target_end)
            else:
                obs_list = []
                factor_issues = [f"Unsupported macro source_provider {factor.source_provider!r} for {factor.factor_id}"]

            issues.extend(factor_issues)
            if obs_list:
                observations_upserted += self._persist_observations_deduped(session, obs_list)
                factors_succeeded += 1
            else:
                factors_failed += 1

        session.flush()
        return {
            "series_synced": len(target_factors),
            "observations_upserted": observations_upserted,
            "factors_succeeded": factors_succeeded,
            "factors_failed": factors_failed,
            "start_date": target_start.isoformat(),
            "end_date": target_end.isoformat(),
            "issues": issues,
        }

    def _persist_observations_deduped(
        self,
        session: Session,
        observations: Sequence[MacroObservationCandidate],
    ) -> int:
        return upsert_macro_observations(session, observations)

    def _resolve_entity_exchanges(
        self,
        session: Session,
        entity_ids: Sequence[UUID] | None,
    ) -> list[tuple[UUID, str]]:
        stmt = select(Entity.entity_id).where(Entity.entity_type == "EQUITY").order_by(Entity.entity_id.asc())
        if entity_ids is not None:
            stmt = stmt.where(Entity.entity_id.in_(list(entity_ids)))
        target_ids = list(session.execute(stmt).scalars().all())

        resolved: list[tuple[UUID, str]] = []
        for eid in target_ids:
            meta_exch = (
                session.execute(
                    select(EntityMetadataHistory.primary_exchange)
                    .where(EntityMetadataHistory.entity_id == eid)
                    .order_by(EntityMetadataHistory.valid_from.desc())
                )
                .scalars()
                .first()
            )
            if meta_exch:
                resolved.append((eid, meta_exch))
                continue
            ident_exch = (
                session.execute(
                    select(SecurityIdentifier.exchange)
                    .where(SecurityIdentifier.entity_id == eid)
                    .order_by(SecurityIdentifier.valid_from.desc())
                )
                .scalars()
                .first()
            )
            if ident_exch:
                resolved.append((eid, ident_exch))
                continue
            price_exch = (
                session.execute(
                    select(EodPrice.exchange)
                    .where(EodPrice.entity_id == eid)
                    .order_by(EodPrice.trade_date.desc())
                )
                .scalars()
                .first()
            )
            if price_exch:
                resolved.append((eid, price_exch))
        return resolved

    def _load_equity_returns(
        self,
        session: Session,
        entity_id: UUID,
        exchange: str,
        max_date: date | None = None,
    ) -> list[EquityReturnPoint]:
        stmt = (
            select(EodPrice)
            .where(
                and_(
                    EodPrice.entity_id == entity_id,
                    EodPrice.exchange == exchange,
                )
            )
            .order_by(EodPrice.trade_date.asc())
        )
        if max_date is not None:
            stmt = stmt.where(EodPrice.trade_date <= max_date)
        rows = list(session.execute(stmt).scalars().all())

        adj_by_date: dict[date, tuple[datetime, float]] = {}
        raw_by_date: dict[date, tuple[datetime, float]] = {}
        for row in rows:
            if row.is_missing:
                continue
            ts_utc = ensure_utc(row.timestamp)
            if row.adjustment_method == "SPLIT_AND_DIVIDEND_TOTAL_RETURN":
                px = row.adjusted_close if row.adjusted_close is not None else row.close
                if px is not None and px > 0:
                    adj_by_date[row.trade_date] = (ts_utc, float(px))
            elif row.adjustment_method == "RAW_UNADJUSTED" and row.close is not None and row.close > 0:
                raw_by_date[row.trade_date] = (ts_utc, float(row.close))

        all_dates = sorted(set(adj_by_date) | set(raw_by_date))
        if len(all_dates) < 2:
            return []

        returns: list[EquityReturnPoint] = []
        for idx in range(1, len(all_dates)):
            prev_date = all_dates[idx - 1]
            curr_date = all_dates[idx]
            if prev_date in adj_by_date and curr_date in adj_by_date:
                _, prev_px = adj_by_date[prev_date]
                curr_ts, curr_px = adj_by_date[curr_date]
                basis = "SPLIT_AND_DIVIDEND_TOTAL_RETURN"
            elif prev_date in raw_by_date and curr_date in raw_by_date:
                _, prev_px = raw_by_date[prev_date]
                curr_ts, curr_px = raw_by_date[curr_date]
                basis = "RAW_UNADJUSTED"
            else:
                continue
            simple_ret = (curr_px - prev_px) / prev_px
            returns.append((curr_date, curr_ts, simple_ret, basis))
        return returns

    def _resolve_snapshot_points(
        self,
        session: Session,
        exchange: str,
        equity_returns: Sequence[EquityReturnPoint],
        snapshot_dates: Sequence[date] | None,
    ) -> list[tuple[date, datetime]]:
        if not equity_returns and not snapshot_dates:
            return []

        if snapshot_dates is not None:
            target_dates = sorted(set(snapshot_dates))
        else:
            month_last: dict[tuple[int, int], date] = {}
            for trade_date, _, _, _ in equity_returns:
                key = (trade_date.year, trade_date.month)
                if key not in month_last or trade_date > month_last[key]:
                    month_last[key] = trade_date
            target_set = set(month_last.values())
            target_set.add(equity_returns[-1][0])
            target_dates = sorted(target_set)

        if not target_dates:
            return []

        cal_rows = (
            session.execute(
                select(ExchangeCalendar.session_date, ExchangeCalendar.session_close_utc).where(
                    and_(
                        ExchangeCalendar.exchange == exchange,
                        ExchangeCalendar.is_trading_day.is_(True),
                        ExchangeCalendar.session_date.in_(target_dates),
                    )
                )
            )
            .all()
        )
        cal_close_map = {row[0]: ensure_utc(row[1]) for row in cal_rows}
        return [
            (d, cal_close_map[d] if d in cal_close_map else _default_exchange_close_utc(d, exchange))
            for d in target_dates
        ]

    def _load_macro_observations(
        self,
        session: Session,
        factor_id: str,
    ) -> list[MacroObsPoint]:
        rows = (
            session.execute(
                select(
                    MacroFactorObservation.observation_date,
                    MacroFactorObservation.published_at_utc,
                    MacroFactorObservation.return_1d,
                    MacroFactorObservation.is_missing,
                )
                .where(MacroFactorObservation.factor_id == factor_id)
                .order_by(MacroFactorObservation.observation_date.asc())
            )
            .all()
        )
        return [
            (row[0], ensure_utc(row[1]), float(row[2]) if row[2] is not None else None, bool(row[3]))
            for row in rows
        ]

    def compute_exposures_from_series(
        self,
        *,
        entity_id: UUID,
        exchange: str,
        factor_id: str,
        factor_provider: str,
        window_sessions: int,
        snapshots: Sequence[tuple[date, datetime]],
        equity_returns: Sequence[EquityReturnPoint],
        factor_observations: Sequence[MacroObsPoint],
        calculation_version: str | None = None,
        min_obs: int = 20,
        computed_at_utc: datetime | None = None,
    ) -> list[MacroExposureRecord]:
        intervals = build_exposure_intervals(snapshots)
        if not intervals:
            return []

        calc_ver = calculation_version or self.calculation_version
        now_utc = ensure_utc(computed_at_utc) if computed_at_utc is not None else datetime.now(UTC)

        records: list[MacroExposureRecord] = []
        for snap_date, snap_utc, valid_from, valid_to in intervals:
            trailing_equity = [
                pt for pt in equity_returns if pt[0] <= snap_date and pt[1] <= snap_utc
            ][-window_sessions:]

            eligible_factor: dict[date, tuple[datetime, float]] = {}
            for obs_date, pub_utc, ret_1d, is_missing in factor_observations:
                obs_pub = ensure_utc(pub_utc)
                if obs_pub <= snap_utc and not is_missing and ret_1d is not None:
                    eligible_factor[obs_date] = (obs_pub, ret_1d)

            if not trailing_equity:
                status: ExposureStatus = "MISSING_FACTOR_DATA" if not eligible_factor else "INSUFFICIENT_HISTORY"
                records.append(
                    MacroExposureRecord(
                        entity_id=entity_id,
                        factor_id=factor_id,
                        exchange=exchange,
                        window_sessions=window_sessions,
                        as_of_date=snap_date,
                        as_of_utc=snap_utc,
                        valid_from=valid_from,
                        valid_to=valid_to,
                        sample_size=0,
                        exposure_status=status,
                        calculation_version=calc_ver,
                        computed_at_utc=now_utc,
                        lineage_json={
                            "factor_id": factor_id,
                            "source_provider": factor_provider,
                            "window_sessions": window_sessions,
                            "window_start_date": None,
                            "window_end_date": None,
                            "max_factor_published_at_utc": None,
                            "equity_price_basis": None,
                            "aligned_dates_count": 0,
                        },
                    )
                )
                continue

            min_trail_date = trailing_equity[0][0]
            max_trail_date = trailing_equity[-1][0]

            aligned_dates: list[date] = []
            stock_vec: list[float] = []
            factor_vec: list[float] = []
            pub_timestamps: list[datetime] = []
            bases: set[str] = set()

            for trade_date, _, stk_ret, basis in trailing_equity:
                match = eligible_factor.get(trade_date)
                if match is not None:
                    fac_pub, fac_ret = match
                    aligned_dates.append(trade_date)
                    stock_vec.append(stk_ret)
                    factor_vec.append(fac_ret)
                    pub_timestamps.append(fac_pub)
                    bases.add(basis)

            sample_size = len(aligned_dates)
            has_factor_in_window = any(min_trail_date <= d <= max_trail_date for d in eligible_factor)

            if sample_size == 0 and not has_factor_in_window:
                corr = beta = beta_se = t_stat = p_value = r_squared = is_sig = None
                exp_status: ExposureStatus = "MISSING_FACTOR_DATA"
            else:
                corr, beta, beta_se, t_stat, p_value, r_squared, is_sig, exp_status = compute_rolling_ols_exposure(
                    stock_vec,
                    factor_vec,
                    min_obs=min_obs,
                )

            if len(bases) == 1:
                price_basis: str | None = next(iter(bases))
            elif len(bases) > 1:
                price_basis = "MIXED"
            else:
                price_basis = None

            records.append(
                MacroExposureRecord(
                    entity_id=entity_id,
                    factor_id=factor_id,
                    exchange=exchange,
                    window_sessions=window_sessions,
                    as_of_date=snap_date,
                    as_of_utc=snap_utc,
                    valid_from=valid_from,
                    valid_to=valid_to,
                    sample_size=sample_size,
                    rolling_corr=corr,
                    rolling_beta=beta,
                    beta_std_error=beta_se,
                    t_statistic=t_stat,
                    p_value=p_value,
                    r_squared=r_squared,
                    is_significant_5pct=is_sig,
                    exposure_status=exp_status,
                    calculation_version=calc_ver,
                    computed_at_utc=now_utc,
                    lineage_json={
                        "factor_id": factor_id,
                        "source_provider": factor_provider,
                        "window_sessions": window_sessions,
                        "window_start_date": aligned_dates[0].isoformat() if aligned_dates else None,
                        "window_end_date": aligned_dates[-1].isoformat() if aligned_dates else None,
                        "max_factor_published_at_utc": (
                            max(pub_timestamps).isoformat() if pub_timestamps else None
                        ),
                        "equity_price_basis": price_basis,
                        "aligned_dates_count": sample_size,
                    },
                )
            )
        return records

    def _persist_interval_batch(self, session: Session, records: Sequence[MacroExposureRecord]) -> int:
        if not records:
            return 0
        ordered = sorted(records, key=lambda r: r.valid_from)
        entity_id = ordered[0].entity_id
        factor_id = ordered[0].factor_id
        window_sessions = ordered[0].window_sessions
        calculation_version = ordered[0].calculation_version

        existing_rows = list(
            session.execute(
                select(MacroRollingExposure).where(
                    and_(
                        MacroRollingExposure.entity_id == entity_id,
                        MacroRollingExposure.factor_id == factor_id,
                        MacroRollingExposure.window_sessions == window_sessions,
                        MacroRollingExposure.calculation_version == calculation_version,
                    )
                )
            )
            .scalars()
            .all()
        )
        new_valid_froms = {r.valid_from for r in ordered}
        for row in existing_rows:
            if ensure_utc(row.valid_from) not in new_valid_froms:
                session.delete(row)
        session.flush()

        for rec in ordered:
            upsert_entity_macro_exposures(session, [rec])
            session.flush()
        return len(ordered)

    def compute_and_persist_macro_exposures(
        self,
        session: Session,
        entity_ids: Sequence[UUID] | None = None,
        factor_ids: Sequence[str] | None = None,
        window_sessions: tuple[int, ...] = (60, 120),
        snapshot_dates: Sequence[date] | None = None,
        calculation_version: str | None = None,
        min_obs: int = 20,
    ) -> dict[str, Any]:
        factor_stmt = select(MacroFactorSeries).order_by(MacroFactorSeries.factor_id.asc())
        if factor_ids is not None:
            factor_stmt = factor_stmt.where(MacroFactorSeries.factor_id.in_(list(factor_ids)))
        factors = list(session.execute(factor_stmt).scalars().all())
        if not factors:
            return {
                "entities_evaluated": 0,
                "factors_evaluated": 0,
                "windows": list(window_sessions),
                "records_persisted": 0,
                "computed_count": 0,
                "insufficient_history_count": 0,
                "missing_factor_data_count": 0,
                "significant_5pct_count": 0,
                "issues": ["No macro_factor_series found; run sync_macro_factors first."],
            }

        factor_obs_cache: dict[str, list[MacroObsPoint]] = {
            f.factor_id: self._load_macro_observations(session, f.factor_id) for f in factors
        }
        entity_exchanges = self._resolve_entity_exchanges(session, entity_ids)
        max_snap_date = max(snapshot_dates) if snapshot_dates else None

        records_persisted = 0
        computed_count = 0
        insufficient_count = 0
        missing_factor_count = 0
        significant_count = 0
        issues: list[str] = []

        for eid, exchange in entity_exchanges:
            equity_returns = self._load_equity_returns(session, eid, exchange, max_date=max_snap_date)
            snapshots = self._resolve_snapshot_points(session, exchange, equity_returns, snapshot_dates)
            if not snapshots:
                issues.append(f"No snapshot points available for entity {eid} ({exchange}).")
                continue

            for factor in factors:
                obs_points = factor_obs_cache.get(factor.factor_id, [])
                for window in window_sessions:
                    recs = self.compute_exposures_from_series(
                        entity_id=eid,
                        exchange=exchange,
                        factor_id=factor.factor_id,
                        factor_provider=factor.source_provider,
                        window_sessions=window,
                        snapshots=snapshots,
                        equity_returns=equity_returns,
                        factor_observations=obs_points,
                        calculation_version=calculation_version,
                        min_obs=min_obs,
                    )
                    records_persisted += self._persist_interval_batch(session, recs)
                    for rec in recs:
                        if rec.exposure_status == "COMPUTED":
                            computed_count += 1
                            if rec.is_significant_5pct:
                                significant_count += 1
                        elif rec.exposure_status == "INSUFFICIENT_HISTORY":
                            insufficient_count += 1
                        elif rec.exposure_status == "MISSING_FACTOR_DATA":
                            missing_factor_count += 1

        return {
            "entities_evaluated": len(entity_exchanges),
            "factors_evaluated": len(factors),
            "windows": list(window_sessions),
            "records_persisted": records_persisted,
            "computed_count": computed_count,
            "insufficient_history_count": insufficient_count,
            "missing_factor_data_count": missing_factor_count,
            "significant_5pct_count": significant_count,
            "issues": issues,
        }
