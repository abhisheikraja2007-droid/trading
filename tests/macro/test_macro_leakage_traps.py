from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from uuid import uuid4

import numpy as np
import pytest
from sqlalchemy import and_, delete, func, select

from macro.exposure_service import ExposureHypothesisCandidate, upsert_exposure_hypothesis
from macro.factor_ingestion import VintageObservationCandidate, upsert_vintage_observations
from macro.factor_registry import sync_macro_factor_registry
from macro.rolling_exposure import RollingExposureEngine
from macro.statistics import ValidationPolicy
from pit_research.config import get_settings
from pit_research.db.engine import session_scope
from pit_research.db.models import (
    Entity,
    EntityMacroExposure,
    EodPrice,
    ExchangeCalendar,
    MacroFactorObservation,
    MacroRollingExposure,
    SecurityIdentifier,
)


def _trading_dates(n: int, start: date = date(2025, 1, 2)) -> list[date]:
    out: list[date] = []
    cur = start
    while len(out) < n:
        if cur.weekday() < 5:
            out.append(cur)
        cur = cur + timedelta(days=1)
    return out


@pytest.mark.integration
def test_independent_future_macro_and_price_leakage_trap_at_date_t() -> None:
    test_url = get_settings().test_database_url
    eid = uuid4()
    test_exchange = "XNYS"
    factor_code = "BRENT_CRUDE"
    all_dates = _trading_dates(110)
    pre_dates = all_dates[:80]
    future_dates = all_dates[80:]
    cutoff_t = datetime(
        pre_dates[-1].year, pre_dates[-1].month, pre_dates[-1].day, 21, 5, tzinfo=UTC
    )
    injected_obs_dates: list[date] = []

    try:
        with session_scope(test_url) as session:
            sync_macro_factor_registry(session)
            session.add(
                Entity(
                    entity_id=eid,
                    entity_type="EQUITY",
                    primary_country="US",
                    legal_name="Leakage Trap Energy Inc",
                    country="US",
                    status="ACTIVE",
                    source_provider="test_leakage",
                    source_record_id=f"leak_ent_{eid}",
                    raw_payload_ref="test://leakage",
                    processing_version="test_v1",
                )
            )
            session.flush()
            session.add(
                SecurityIdentifier(
                    identifier_id=uuid4(),
                    entity_id=eid,
                    ticker=f"LK{str(eid)[:6].upper()}",
                    exchange=test_exchange,
                    isin=f"US{str(eid).replace('-', '')[:10].upper()}",
                    cik=None,
                    valid_from=datetime(2024, 1, 1, 0, 0, tzinfo=UTC),
                    valid_to=None,
                    source_provider="test_leakage",
                    source_record_id=f"leak_sec_{eid}",
                    raw_payload_ref="test://leakage",
                    processing_version="test_v1",
                )
            )

            existing_cal = set(
                session.execute(
                    select(ExchangeCalendar.session_date).where(ExchangeCalendar.exchange == test_exchange)
                )
                .scalars()
                .all()
            )
            for d in all_dates:
                if d not in existing_cal:
                    op_utc = datetime(d.year, d.month, d.day, 14, 30, tzinfo=UTC)
                    cl_utc = datetime(d.year, d.month, d.day, 21, 0, tzinfo=UTC)
                    session.add(
                        ExchangeCalendar(
                            session_id=uuid4(),
                            exchange=test_exchange,
                            session_date=d,
                            timezone="America/New_York",
                            session_type="REGULAR",
                            market_open_local=datetime(d.year, d.month, d.day, 9, 30),
                            market_close_local=datetime(d.year, d.month, d.day, 16, 0),
                            session_open_utc=op_utc,
                            session_close_utc=cl_utc,
                            is_trading_day=True,
                            calendar_source="test_leakage",
                            calendar_version="v1",
                            last_verified_at=cutoff_t,
                        )
                    )

            rng = np.random.default_rng(999)
            stock_px = Decimal("100.0")
            factor_px = Decimal("80.0")
            pre_factor_rows: list[VintageObservationCandidate] = []

            for d in pre_dates:
                close_utc = datetime(d.year, d.month, d.day, 21, 0, tzinfo=UTC)
                f_ret = float(rng.normal(0.0, 0.015))
                s_ret = 1.6 * f_ret + float(rng.normal(0.0, 0.002))
                factor_px = factor_px * Decimal(f"{1.0 + f_ret:.8f}")
                stock_px = stock_px * Decimal(f"{1.0 + s_ret:.8f}")
                session.add(
                    EodPrice(
                        entity_id=eid,
                        timestamp=close_utc,
                        trade_date=d,
                        exchange=test_exchange,
                        open=stock_px,
                        high=stock_px,
                        low=stock_px,
                        close=stock_px,
                        volume=100000,
                        adjusted_close=stock_px,
                        split_factor=Decimal("1.0"),
                        face_value=Decimal("1.0"),
                        currency="USD",
                        adjustment_method="SPLIT_AND_DIVIDEND_TOTAL_RETURN",
                        source_provider="test_leakage",
                        source_record_id=f"px_{eid}_{d.isoformat()}",
                        raw_payload_ref="test://px",
                        processing_version="test_v1",
                        retrieved_at=cutoff_t,
                        is_missing=False,
                    )
                )
                pre_factor_rows.append(
                    VintageObservationCandidate(
                        factor_code=factor_code,
                        observation_date=d,
                        observation_value=factor_px.quantize(Decimal("0.0001")),
                        market_close_utc=close_utc,
                        source_published_at=close_utc,
                        source_published_at_utc=close_utc,
                        retrieved_at_utc=cutoff_t,
                        source_timezone="America/New_York",
                        source_record_id=f"leak_fac:{d.isoformat()}:r1",
                        revision_number=1,
                        source_provider="test_leakage",
                        data_quality_status="VERIFIED",
                        raw_payload_reference="test://fac",
                        payload_sha256="e" * 64,
                        is_missing=False,
                    )
                )
                injected_obs_dates.append(d)

            upsert_vintage_observations(session, pre_factor_rows)
            upsert_exposure_hypothesis(
                session,
                ExposureHypothesisCandidate(
                    entity_id=eid,
                    factor_code=factor_code,
                    exposure_category="REVENUE",
                    valid_from=datetime(pre_dates[0].year, pre_dates[0].month, pre_dates[0].day, 14, 30, tzinfo=UTC),
                    expected_sign=1,
                    hypothesis_description="Pre-T exposure hypothesis.",
                    evidence_source_ref="test:hyp_pre",
                    evidence_published_at_utc=datetime(
                        pre_dates[0].year, pre_dates[0].month, pre_dates[0].day, 14, 0, tzinfo=UTC
                    ),
                ),
            )
            session.flush()

            engine = RollingExposureEngine(
                policy=ValidationPolicy(min_observations=60, refute_min_observations=60),
                calculation_version="leakage_test_v1",
            )
            baseline_records = engine.evaluate_entity_factors(
                session,
                entity_id=eid,
                as_of_utc=cutoff_t,
                factor_codes=[factor_code],
            )
            assert len(baseline_records) == 1
            base = baseline_records[0]
            assert base.corr_60 is not None
            assert base.rolling_beta is not None
            assert base.hypothesis_status == "CONFIRMED"

            n_persisted = engine.persist_evaluations(session, baseline_records)
            assert n_persisted == 1

            future_factor_rows: list[VintageObservationCandidate] = []
            for d in future_dates:
                close_utc = datetime(d.year, d.month, d.day, 21, 0, tzinfo=UTC)
                f_ret = -0.05 if d.day % 2 == 0 else 0.04
                s_ret = -2.5 * f_ret
                factor_px = factor_px * Decimal(f"{1.0 + f_ret:.8f}")
                stock_px = stock_px * Decimal(f"{1.0 + s_ret:.8f}")
                session.add(
                    EodPrice(
                        entity_id=eid,
                        timestamp=close_utc,
                        trade_date=d,
                        exchange=test_exchange,
                        open=stock_px,
                        high=stock_px,
                        low=stock_px,
                        close=stock_px,
                        volume=100000,
                        adjusted_close=stock_px,
                        split_factor=Decimal("1.0"),
                        face_value=Decimal("1.0"),
                        currency="USD",
                        adjustment_method="SPLIT_AND_DIVIDEND_TOTAL_RETURN",
                        source_provider="test_leakage",
                        source_record_id=f"px_{eid}_{d.isoformat()}",
                        raw_payload_ref="test://px_future",
                        processing_version="test_v1",
                        retrieved_at=close_utc,
                        is_missing=False,
                    )
                )
                future_factor_rows.append(
                    VintageObservationCandidate(
                        factor_code=factor_code,
                        observation_date=d,
                        observation_value=factor_px.quantize(Decimal("0.0001")),
                        market_close_utc=close_utc,
                        source_published_at=close_utc,
                        source_published_at_utc=close_utc,
                        retrieved_at_utc=close_utc,
                        source_timezone="America/New_York",
                        source_record_id=f"leak_fac_fut:{d.isoformat()}:r1",
                        revision_number=1,
                        source_provider="test_leakage",
                        data_quality_status="VERIFIED",
                        raw_payload_reference="test://fac_future",
                        payload_sha256="f" * 64,
                        is_missing=False,
                    )
                )
                injected_obs_dates.append(d)

            future_revision = VintageObservationCandidate(
                factor_code=factor_code,
                observation_date=pre_dates[-5],
                observation_value=Decimal("999.0000"),
                market_close_utc=datetime(
                    pre_dates[-5].year, pre_dates[-5].month, pre_dates[-5].day, 21, 0, tzinfo=UTC
                ),
                source_published_at=cutoff_t + timedelta(days=5),
                source_published_at_utc=cutoff_t + timedelta(days=5),
                retrieved_at_utc=cutoff_t + timedelta(days=5),
                source_timezone="America/New_York",
                source_record_id=f"leak_fac_rev:{pre_dates[-5].isoformat()}:r99",
                revision_number=99,
                source_provider="test_leakage",
                data_quality_status="REVISED",
                raw_payload_reference="test://fac_rev_future",
                payload_sha256="9" * 64,
                is_missing=False,
            )
            upsert_vintage_observations(session, [*future_factor_rows, future_revision])

            fut_hyp_anchor = datetime(
                future_dates[0].year, future_dates[0].month, future_dates[0].day, 14, 30, tzinfo=UTC
            )
            upsert_exposure_hypothesis(
                session,
                ExposureHypothesisCandidate(
                    entity_id=eid,
                    factor_code=factor_code,
                    exposure_category="COST",
                    valid_from=fut_hyp_anchor,
                    expected_sign=-1,
                    hypothesis_description="Future regime flip that must NOT leak backward to T.",
                    evidence_source_ref="test:hyp_fut",
                    evidence_published_at_utc=fut_hyp_anchor,
                ),
            )
            session.flush()

            after_future_records = engine.evaluate_entity_factors(
                session,
                entity_id=eid,
                as_of_utc=cutoff_t,
                factor_codes=[factor_code],
            )
            assert len(after_future_records) == 1
            recheck = after_future_records[0]

            assert recheck.input_window_hash == base.input_window_hash
            assert recheck.corr_60 == base.corr_60
            assert recheck.rolling_beta == base.rolling_beta
            assert recheck.newey_west_p == base.newey_west_p
            assert recheck.hypothesis_status == base.hypothesis_status
            assert recheck.expected_sign == base.expected_sign

            engine.persist_evaluations(session, baseline_records)
            persisted_count = session.execute(
                select(func.count(MacroRollingExposure.exposure_id)).where(
                    and_(
                        MacroRollingExposure.entity_id == eid,
                        MacroRollingExposure.calculation_version == "leakage_test_v1",
                    )
                )
            ).scalar_one()
            assert persisted_count == 1
    finally:
        with session_scope(test_url) as session:
            session.execute(delete(MacroRollingExposure).where(MacroRollingExposure.entity_id == eid))
            session.execute(delete(EntityMacroExposure).where(EntityMacroExposure.entity_id == eid))
            session.execute(delete(EodPrice).where(EodPrice.entity_id == eid))
            session.execute(delete(SecurityIdentifier).where(SecurityIdentifier.entity_id == eid))
            session.execute(delete(Entity).where(Entity.entity_id == eid))
            if injected_obs_dates:
                session.execute(
                    delete(MacroFactorObservation).where(
                        and_(
                            MacroFactorObservation.source_provider == "test_leakage",
                            MacroFactorObservation.observation_date.in_(injected_obs_dates),
                        )
                    )
                )
