import calendar
import math
import re
from collections import defaultdict
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from pit_research.config import get_settings
from pit_research.db.engine import get_engine, session_scope
from pit_research.db.models import (
    Entity,
    EodPrice,
    EventStudyResultRecord,
    Filing,
    ForensicFlag,
    ForensicRuleVersion,
    MacroFactorObservation,
    MacroFactorSeries,
    MacroRollingExposure,
    PredictiveFoldResult,
    PredictivePrediction,
    PredictiveValidationRun,
    SecurityIdentifier,
)
from pit_research.db.temporal import OPEN_ENDED_VALID_TO, ensure_utc
from pit_research.macro import RollingMacroExposureEngine, get_default_macro_factors
from pit_research.phase2.contracts import (
    FoldResult,
    ForensicRuleSpec,
    MacroExposureRecord,
    PredictionRecord,
    ValidationConfig,
)
from pit_research.phase2.repositories import (
    upsert_entity_macro_exposures,
    upsert_forensic_rule_versions,
    upsert_macro_series,
)
from pit_research.predictive import (
    FEATURE_COLUMNS,
    EventFeatureRow,
    PurgedWalkForwardValidator,
    build_pit_feature_matrix,
    compute_event_features,
    run_leakage_audit,
)

SHA256_RE = re.compile(r"^[0-9a-fA-F]{64}$")


def _get_live_db_url() -> str:
    url = get_settings().database_url
    if not url:
        pytest.skip("DATABASE_URL not configured.")
    return url


def _get_test_db_url() -> str:
    url = get_settings().test_database_url or ""
    if not url or "pit_research_test" not in url:
        pytest.skip("TEST_DATABASE_URL for pit_research_test not configured.")
    return url


def _make_clean_feature_rows(n_events: int = 80) -> list[EventFeatureRow]:
    rows: list[EventFeatureRow] = []
    base = date(2023, 1, 2)
    day_offset = 0
    for i in range(n_events):
        while (base + timedelta(days=day_offset)).weekday() >= 5:
            day_offset += 1
        d = base + timedelta(days=day_offset)
        day_offset += 2
        anchor_utc = datetime(d.year, d.month, d.day, 14, 30, tzinfo=UTC)
        as_of_utc = anchor_utc - timedelta(hours=4)
        features = {col: 0.0 for col in FEATURE_COLUMNS}
        features["prior_flag_count"] = float(i % 4)
        features["trailing_ret_20d"] = 0.01 * ((i % 5) - 2)
        features["is_us_market"] = 1.0
        y_val = 0.01 * features["prior_flag_count"] - 0.02 * features["trailing_ret_20d"]
        rows.append(
            EventFeatureRow(
                event_id=uuid4(),
                entity_id=uuid4(),
                market="US",
                exchange="XNYS",
                filing_type="10-K",
                event_anchor_utc=anchor_utc,
                event_anchor_date=d,
                horizon_days=5,
                target_name="market_car_t5",
                y_true=y_val,
                market_car=y_val,
                result_status="COMPLETE",
                features_as_of_utc=as_of_utc,
                max_source_ts_utc=as_of_utc,
                features=features,
            )
        )
    return rows


@pytest.mark.integration
def test_schema_and_mariadb_temporal_period_enforcement() -> None:
    live_url = _get_live_db_url()
    live_engine = get_engine(live_url)

    with live_engine.connect() as conn:
        ddl_rules = conn.execute(text("SHOW CREATE TABLE forensic_rule_versions")).fetchone()
        assert ddl_rules is not None
        rules_sql = str(ddl_rules[1])
        assert "PERIOD FOR `app_period` (`valid_from`, `valid_to`)" in rules_sql
        assert "UNIQUE KEY `uq_forensic_rule_no_overlap` (`rule_id`,`app_period` WITHOUT OVERLAPS)" in rules_sql

        ddl_macro = conn.execute(text("SHOW CREATE TABLE macro_rolling_exposures")).fetchone()
        assert ddl_macro is not None
        macro_sql = str(ddl_macro[1])
        assert "PERIOD FOR `app_period` (`valid_from`, `valid_to`)" in macro_sql
        assert (
            "UNIQUE KEY `uq_macro_exp_no_overlap` "
            "(`entity_id`,`factor_id`,`window_sessions`,`calculation_version`,`app_period` WITHOUT OVERLAPS)"
        ) in macro_sql

        stats_rows = conn.execute(
            text(
                "SELECT TABLE_NAME, INDEX_NAME, NON_UNIQUE, COLUMN_NAME, SEQ_IN_INDEX "
                "FROM information_schema.STATISTICS "
                "WHERE TABLE_SCHEMA = DATABASE() "
                "  AND TABLE_NAME IN ('forensic_rule_versions', 'macro_rolling_exposures') "
                "  AND INDEX_NAME IN ('uq_forensic_rule_no_overlap', 'uq_macro_exp_no_overlap') "
                "ORDER BY TABLE_NAME, INDEX_NAME, SEQ_IN_INDEX"
            )
        ).fetchall()

    by_index: dict[tuple[str, str], list[tuple[int, str]]] = defaultdict(list)
    for tbl_name, idx_name, non_unique, col_name, _seq in stats_rows:
        by_index[(str(tbl_name), str(idx_name))].append((int(non_unique), str(col_name)))

    rule_idx_cols = by_index[("forensic_rule_versions", "uq_forensic_rule_no_overlap")]
    assert [col for _, col in rule_idx_cols] == ["rule_id", "valid_to", "valid_from"]
    assert all(non_uniq == 0 for non_uniq, _ in rule_idx_cols)

    macro_idx_cols = by_index[("macro_rolling_exposures", "uq_macro_exp_no_overlap")]
    assert [col for _, col in macro_idx_cols] == [
        "entity_id",
        "factor_id",
        "window_sessions",
        "calculation_version",
        "valid_to",
        "valid_from",
    ]
    assert all(non_uniq == 0 for non_uniq, _ in macro_idx_cols)

    test_url = _get_test_db_url()
    test_engine = get_engine(test_url)
    test_rule_id = f"PIT_VERIFY_RULE_{uuid4().hex[:12]}"
    test_entity_id = uuid4()
    test_calc_ver = f"pit_verify_{uuid4().hex[:8]}"
    factor_id = "US_10Y_YIELD"

    try:
        with session_scope(test_url) as session:
            upsert_macro_series(session, [get_default_macro_factors()[0]])
            session.add(
                Entity(
                    entity_id=test_entity_id,
                    entity_type="EQUITY",
                    primary_country="US",
                    legal_name="PiT Verifier Temporal Entity",
                    country="US",
                    status="ACTIVE",
                    source_provider="pit_verifier",
                    source_record_id=f"ent_{test_entity_id}",
                    raw_payload_ref="verifier://memory",
                    processing_version="v1",
                )
            )
            session.flush()

            t0 = datetime(2025, 1, 1, tzinfo=UTC)
            t1 = datetime(2025, 6, 1, tzinfo=UTC)
            upsert_forensic_rule_versions(
                session,
                [
                    ForensicRuleSpec(
                        rule_id=test_rule_id,
                        rule_version="v1.0.0",
                        market="US",
                        category="GOVERNANCE",
                        severity="HIGH",
                        description="Initial rule interval",
                        parameters={},
                        valid_from=t0,
                        valid_to=t1,
                    ),
                    ForensicRuleSpec(
                        rule_id=test_rule_id,
                        rule_version="v2.0.0",
                        market="US",
                        category="GOVERNANCE",
                        severity="HIGH",
                        description="Contiguous rule interval",
                        parameters={},
                        valid_from=t1,
                        valid_to=OPEN_ENDED_VALID_TO,
                    ),
                ],
            )
            upsert_entity_macro_exposures(
                session,
                [
                    MacroExposureRecord(
                        entity_id=test_entity_id,
                        factor_id=factor_id,
                        exchange="XNYS",
                        window_sessions=60,
                        as_of_date=t1.date(),
                        as_of_utc=t1,
                        valid_from=t0,
                        valid_to=t1,
                        sample_size=60,
                        rolling_corr=0.1,
                        rolling_beta=0.2,
                        beta_std_error=0.05,
                        t_statistic=4.0,
                        p_value=0.0002,
                        r_squared=0.15,
                        is_significant_5pct=True,
                        exposure_status="COMPUTED",
                        calculation_version=test_calc_ver,
                        computed_at_utc=t1,
                        lineage_json={"verifier": True},
                    ),
                    MacroExposureRecord(
                        entity_id=test_entity_id,
                        factor_id=factor_id,
                        exchange="XNYS",
                        window_sessions=60,
                        as_of_date=date(2025, 7, 1),
                        as_of_utc=datetime(2025, 7, 1, tzinfo=UTC),
                        valid_from=t1,
                        valid_to=OPEN_ENDED_VALID_TO,
                        sample_size=60,
                        rolling_corr=0.15,
                        rolling_beta=0.25,
                        beta_std_error=0.05,
                        t_statistic=5.0,
                        p_value=0.0001,
                        r_squared=0.20,
                        is_significant_5pct=True,
                        exposure_status="COMPUTED",
                        calculation_version=test_calc_ver,
                        computed_at_utc=datetime(2025, 7, 1, tzinfo=UTC),
                        lineage_json={"verifier": True},
                    ),
                ],
            )

        with pytest.raises(IntegrityError), test_engine.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO forensic_rule_versions "
                    "(rule_uid, rule_id, rule_version, market, category, severity, description, "
                    "parameters_json, valid_from, valid_to, is_active) "
                    "VALUES (:uid, :rid, 'v1.5.0', 'US', 'GOVERNANCE', 'HIGH', 'Overlap', '{}', "
                    "'2025-03-01 00:00:00.000000', '2025-09-01 00:00:00.000000', 1)"
                ),
                {"uid": str(uuid4()), "rid": test_rule_id},
            )

        with pytest.raises(IntegrityError), test_engine.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO macro_rolling_exposures "
                    "(exposure_id, entity_id, factor_id, exchange, window_sessions, as_of_date, as_of_utc, "
                    "valid_from, valid_to, sample_size, exposure_status, calculation_version, lineage_json) "
                    "VALUES (:eid_row, :ent, :fid, 'XNYS', 60, '2025-04-01', '2025-04-01 20:00:00.000000', "
                    "'2025-04-01 00:00:00.000000', '2025-08-01 00:00:00.000000', 60, 'COMPUTED', :cv, '{}')"
                ),
                {
                    "eid_row": str(uuid4()),
                    "ent": str(test_entity_id),
                    "fid": factor_id,
                    "cv": test_calc_ver,
                },
            )
    finally:
        with test_engine.begin() as conn:
            conn.execute(
                text("DELETE FROM macro_rolling_exposures WHERE calculation_version = :cv AND entity_id = :ent"),
                {"cv": test_calc_ver, "ent": str(test_entity_id)},
            )
            conn.execute(
                text("DELETE FROM forensic_rule_versions WHERE rule_id = :rid"),
                {"rid": test_rule_id},
            )
            conn.execute(
                text("DELETE FROM entities WHERE entity_id = :ent"),
                {"ent": str(test_entity_id)},
            )


@pytest.mark.integration
def test_live_forensic_traceability_and_zero_lookahead_audit() -> None:
    live_url = _get_live_db_url()
    live_engine = get_engine(live_url)

    with Session(live_engine) as session:
        rules = list(session.execute(select(ForensicRuleVersion)).scalars().all())
        assert len(rules) >= 11
        for rule in rules:
            assert ensure_utc(rule.valid_to) > ensure_utc(rule.valid_from)

        flags = list(session.execute(select(ForensicFlag)).scalars().all())
        assert len(flags) > 0

        for flag in flags:
            pub = ensure_utc(flag.published_at_utc)
            exec_open = ensure_utc(flag.next_exec_session_open_utc)
            ensure_utc(flag.source_published_at)
            ensure_utc(flag.retrieved_at_utc)
            assert exec_open >= pub
            assert len(flag.payload_sha256) == 64
            assert SHA256_RE.match(flag.payload_sha256) is not None
            assert bool(flag.source_provider.strip())
            assert bool(flag.source_record_id.strip())
            assert bool(flag.raw_payload_reference.strip())
            if flag.market == "IN":
                assert flag.source_timezone == "Asia/Kolkata"
            elif flag.market == "US":
                assert flag.source_timezone == "America/New_York"
            else:
                pytest.fail(f"Unexpected forensic flag market: {flag.market!r}")

        zero_filing_targets = list(
            session.execute(
                select(Entity.entity_id, SecurityIdentifier.ticker)
                .join(SecurityIdentifier, Entity.entity_id == SecurityIdentifier.entity_id)
                .where(SecurityIdentifier.ticker.in_(("DHFL", "HDFC")))
                .distinct()
            ).all()
        )
        found_tickers = {str(ticker) for _, ticker in zero_filing_targets}
        assert {"DHFL", "HDFC"}.issubset(found_tickers)

        for eid, ticker in zero_filing_targets:
            filing_cnt = len(
                session.execute(select(Filing.filing_id).where(Filing.entity_id == eid)).scalars().all()
            )
            assert filing_cnt == 0, f"Expected 0 filings for {ticker}, got {filing_cnt}"
            flag_cnt = len(
                session.execute(select(ForensicFlag.flag_id).where(ForensicFlag.entity_id == eid)).scalars().all()
            )
            assert flag_cnt == 0, f"Fabricated forensic flags found on zero-filing entity {ticker}: {flag_cnt}"


@pytest.mark.integration
def test_live_macro_temporal_and_publication_lag_audit() -> None:
    live_url = _get_live_db_url()
    live_engine = get_engine(live_url)

    with Session(live_engine) as session:
        series_rows = list(session.execute(select(MacroFactorSeries)).scalars().all())
        expected_ids = {f.factor_id for f in get_default_macro_factors()}
        assert len(series_rows) >= len(expected_ids)
        assert expected_ids.issubset({s.factor_id for s in series_rows})

        series_by_id = {s.factor_id: s for s in series_rows}
        assert series_by_id["US_CPI_INDEX"].publication_lag_days == 14

        observations = list(session.execute(select(MacroFactorObservation)).scalars().all())
        assert len(observations) > 0

        for obs in observations:
            pub_utc = ensure_utc(obs.published_at_utc)
            ensure_utc(obs.source_published_at)
            ensure_utc(obs.retrieved_at_utc)
            obs_midnight_utc = datetime(
                obs.observation_date.year,
                obs.observation_date.month,
                obs.observation_date.day,
                tzinfo=UTC,
            )
            assert pub_utc >= obs_midnight_utc
            assert len(obs.payload_sha256) == 64
            assert SHA256_RE.match(obs.payload_sha256) is not None
            assert bool(obs.raw_payload_reference.strip())

            if obs.factor_id == "US_CPI_INDEX":
                last_dom = calendar.monthrange(obs.observation_date.year, obs.observation_date.month)[1]
                month_end = date(obs.observation_date.year, obs.observation_date.month, last_dom)
                min_lagged_utc = datetime(month_end.year, month_end.month, month_end.day, tzinfo=UTC) + timedelta(
                    days=series_by_id["US_CPI_INDEX"].publication_lag_days
                )
                assert pub_utc >= min_lagged_utc

        exposures = list(session.execute(select(MacroRollingExposure)).scalars().all())
        assert len(exposures) > 0

        grouped: dict[tuple[UUID, str, int, str], list[MacroRollingExposure]] = defaultdict(list)
        for exp in exposures:
            as_of = ensure_utc(exp.as_of_utc)
            vf = ensure_utc(exp.valid_from)
            vt = ensure_utc(exp.valid_to)
            assert vt > vf
            max_fac_raw = (exp.lineage_json or {}).get("max_factor_published_at_utc")
            if max_fac_raw is not None:
                assert ensure_utc(datetime.fromisoformat(str(max_fac_raw))) <= as_of
            grouped[(exp.entity_id, exp.factor_id, exp.window_sessions, exp.calculation_version)].append(exp)

        for key, items in grouped.items():
            ordered = sorted(items, key=lambda r: (ensure_utc(r.valid_from), ensure_utc(r.valid_to)))
            for idx in range(1, len(ordered)):
                prev_vt = ensure_utc(ordered[idx - 1].valid_to)
                curr_vf = ensure_utc(ordered[idx].valid_from)
                assert prev_vt <= curr_vf, f"Overlapping macro exposure interval for {key}"
            assert ensure_utc(ordered[-1].valid_to) == OPEN_ENDED_VALID_TO


@pytest.mark.integration
def test_live_purged_walk_forward_and_feature_leakage_audit() -> None:
    live_url = _get_live_db_url()
    live_engine = get_engine(live_url)

    with Session(live_engine) as session:
        runs = list(session.execute(select(PredictiveValidationRun)).scalars().all())
        assert len(runs) > 0

        folds = list(
            session.execute(
                select(PredictiveFoldResult).order_by(
                    PredictiveFoldResult.run_id.asc(),
                    PredictiveFoldResult.fold_index.asc(),
                )
            )
            .scalars()
            .all()
        )
        assert len(folds) > 0

        predictions = list(session.execute(select(PredictivePrediction)).scalars().all())
        assert len(predictions) > 0

        for run in runs:
            assert run.purge_sessions >= 30
            assert run.purge_sessions >= run.horizon_days
            assert run.embargo_sessions >= 30
            assert run.leakage_audit_passed is True

        fold_map: dict[tuple[UUID, int], PredictiveFoldResult] = {}
        folds_by_run: dict[UUID, list[PredictiveFoldResult]] = defaultdict(list)
        for fold in folds:
            tr_start = ensure_utc(fold.train_start_utc)
            tr_end = ensure_utc(fold.train_end_utc)
            p_end = ensure_utc(fold.purge_end_utc)
            te_start = ensure_utc(fold.test_start_utc)
            te_end = ensure_utc(fold.test_end_utc)
            assert tr_start < tr_end <= p_end <= te_start < te_end
            assert fold.n_train_raw == fold.n_purged + fold.n_train_effective
            fold_map[(fold.run_id, fold.fold_index)] = fold
            folds_by_run[fold.run_id].append(fold)

        for run_folds in folds_by_run.values():
            ordered_folds = sorted(run_folds, key=lambda f: f.fold_index)
            for idx in range(1, len(ordered_folds)):
                assert ensure_utc(ordered_folds[idx - 1].test_end_utc) <= ensure_utc(
                    ordered_folds[idx].test_start_utc
                )

        preds_per_fold: dict[tuple[UUID, int], int] = defaultdict(int)
        seen_events_per_run: dict[UUID, set[UUID]] = defaultdict(set)
        for pred in predictions:
            anchor = ensure_utc(pred.event_anchor_utc)
            feat_as_of = ensure_utc(pred.features_as_of_utc)
            assert feat_as_of <= anchor
            assert math.isfinite(pred.y_pred)
            assert pred.event_id not in seen_events_per_run[pred.run_id]
            seen_events_per_run[pred.run_id].add(pred.event_id)

            fold = fold_map[(pred.run_id, pred.fold_index)]
            assert ensure_utc(fold.test_start_utc) <= anchor <= ensure_utc(fold.test_end_utc)
            preds_per_fold[(pred.run_id, pred.fold_index)] += 1

        for key, fold in fold_map.items():
            assert preds_per_fold[key] == fold.n_test


def test_rolling_macro_exposure_excludes_future_t_plus_1s(tmp_path: Path) -> None:
    engine = RollingMacroExposureEngine(raw_payload_dir=tmp_path)
    entity_id = uuid4()
    dates = [date(2025, 1, 2) + timedelta(days=i) for i in range(25)]
    snapshot_date = dates[22]
    snapshot_utc = datetime(snapshot_date.year, snapshot_date.month, snapshot_date.day, 21, 0, tzinfo=UTC)

    base_equity = [
        (
            d,
            datetime(d.year, d.month, d.day, 21, 0, tzinfo=UTC),
            0.001 + 1.5 * (0.01 if idx % 2 == 0 else -0.01),
            "SPLIT_AND_DIVIDEND_TOTAL_RETURN",
        )
        for idx, d in enumerate(dates[:23])
    ]
    base_macro = [
        (
            d,
            datetime(d.year, d.month, d.day, 21, 0, tzinfo=UTC),
            0.01 if idx % 2 == 0 else -0.01,
            False,
        )
        for idx, d in enumerate(dates[:22])
    ]

    baseline = engine.compute_exposures_from_series(
        entity_id=entity_id,
        exchange="XNYS",
        factor_id="SP500_INDEX",
        factor_provider="yfinance",
        window_sessions=60,
        snapshots=[(snapshot_date, snapshot_utc)],
        equity_returns=base_equity,
        factor_observations=base_macro,
        min_obs=20,
    )
    assert len(baseline) == 1
    assert baseline[0].exposure_status == "COMPUTED"
    assert baseline[0].sample_size == 22

    future_macro = [
        *base_macro,
        (snapshot_date, snapshot_utc + timedelta(seconds=1), 99.0, False),
    ]
    future_equity = [
        *base_equity,
        (dates[23], snapshot_utc + timedelta(seconds=1), -99.0, "SPLIT_AND_DIVIDEND_TOTAL_RETURN"),
    ]
    with_future = engine.compute_exposures_from_series(
        entity_id=entity_id,
        exchange="XNYS",
        factor_id="SP500_INDEX",
        factor_provider="yfinance",
        window_sessions=60,
        snapshots=[(snapshot_date, snapshot_utc)],
        equity_returns=future_equity,
        factor_observations=future_macro,
        min_obs=20,
    )
    assert len(with_future) == 1
    assert with_future[0].sample_size == baseline[0].sample_size
    assert with_future[0].rolling_beta == pytest.approx(baseline[0].rolling_beta)
    assert with_future[0].rolling_corr == pytest.approx(baseline[0].rolling_corr)
    max_pub_str = with_future[0].lineage_json["max_factor_published_at_utc"]
    assert ensure_utc(datetime.fromisoformat(str(max_pub_str))) <= snapshot_utc

    insufficient_macro = [
        (
            d,
            snapshot_utc + timedelta(seconds=1)
            if idx >= 18
            else datetime(d.year, d.month, d.day, 21, 0, tzinfo=UTC),
            0.01 if idx % 2 == 0 else -0.01,
            False,
        )
        for idx, d in enumerate(dates[:22])
    ]
    blocked = engine.compute_exposures_from_series(
        entity_id=entity_id,
        exchange="XNYS",
        factor_id="SP500_INDEX",
        factor_provider="yfinance",
        window_sessions=60,
        snapshots=[(snapshot_date, snapshot_utc)],
        equity_returns=base_equity,
        factor_observations=insufficient_macro,
        min_obs=20,
    )
    assert len(blocked) == 1
    assert blocked[0].sample_size == 18
    assert blocked[0].exposure_status == "INSUFFICIENT_HISTORY"
    assert blocked[0].rolling_beta is None


@pytest.mark.integration
def test_build_pit_feature_matrix_excludes_future_t_plus_1s_on_test_db() -> None:
    test_url = _get_test_db_url()
    test_engine = get_engine(test_url)

    entity_id = uuid4()
    filing_id = uuid4()
    result_id = uuid4()
    calc_version = f"pit_feat_verify_{uuid4().hex[:8]}"
    anchor_date = date(2025, 3, 14)
    anchor_utc = datetime(2025, 3, 14, 13, 30, tzinfo=UTC)
    pub_utc = datetime(2025, 3, 14, 12, 0, tzinfo=UTC)
    future_t_plus_1s = anchor_utc + timedelta(seconds=1)

    try:
        with session_scope(test_url) as session:
            upsert_macro_series(session, get_default_macro_factors())
            session.add(
                Entity(
                    entity_id=entity_id,
                    entity_type="EQUITY",
                    primary_country="US",
                    legal_name="PiT Feature Matrix Verifier Corp",
                    country="US",
                    status="ACTIVE",
                    source_provider="pit_verifier",
                    source_record_id=f"ent_{entity_id}",
                    raw_payload_ref="verifier://memory",
                    processing_version="v1",
                )
            )
            session.flush()
            session.add(
                Filing(
                    filing_id=filing_id,
                    entity_id=entity_id,
                    market="US",
                    exchange="XNYS",
                    filing_type="10-K",
                    accession_number=f"0000-{filing_id.hex[:12]}",
                    headline="Verifier 10-K",
                    reporting_period_end=date(2024, 12, 31),
                    source_published_at=pub_utc,
                    source_timezone="America/New_York",
                    published_at_utc=pub_utc,
                    next_exec_session_open_utc=anchor_utc,
                    next_exec_session_date=anchor_date,
                    source_provider="sec_edgar",
                    source_record_id=f"fil_{filing_id}",
                    raw_payload_reference="verifier://filing",
                    payload_sha256="a" * 64,
                    processing_version="v1",
                )
            )
            session.flush()
            session.add(
                EventStudyResultRecord(
                    result_id=result_id,
                    event_id=filing_id,
                    entity_id=entity_id,
                    exchange="XNYS",
                    event_anchor_utc=anchor_utc,
                    benchmark_id="SP500",
                    horizon_days=5,
                    market_car=Decimal("0.02500000"),
                    result_status="COMPLETE",
                    data_quality_flags={},
                    calculation_version=calc_version,
                )
            )
            session.add(
                ForensicFlag(
                    flag_id=uuid4(),
                    entity_id=entity_id,
                    filing_id=filing_id,
                    market="US",
                    exchange="XNYS",
                    rule_id="US_SEC_NT_LATE_FILING",
                    rule_version="v1.0.0",
                    category="LATE_FILING",
                    severity="HIGH",
                    score=Decimal("1.000000"),
                    source_published_at=pub_utc - timedelta(days=1),
                    source_timezone="America/New_York",
                    published_at_utc=pub_utc - timedelta(days=1),
                    next_exec_session_open_utc=anchor_utc - timedelta(days=1),
                    source_provider="sec_edgar",
                    source_record_id=f"past_flag_{entity_id}",
                    evidence_summary="Past flag",
                    evidence_json={},
                    raw_payload_reference="verifier://past_flag",
                    payload_sha256="b" * 64,
                    retrieved_at_utc=pub_utc,
                    detection_status="TRIGGERED",
                )
            )
            session.add(
                ForensicFlag(
                    flag_id=uuid4(),
                    entity_id=entity_id,
                    filing_id=filing_id,
                    market="US",
                    exchange="XNYS",
                    rule_id="US_SEC_8K_RESTATEMENT_4_02",
                    rule_version="v1.0.0",
                    category="RESTATEMENT",
                    severity="CRITICAL",
                    score=Decimal("1.000000"),
                    source_published_at=future_t_plus_1s,
                    source_timezone="America/New_York",
                    published_at_utc=future_t_plus_1s,
                    next_exec_session_open_utc=future_t_plus_1s,
                    source_provider="sec_edgar",
                    source_record_id=f"future_flag_{entity_id}",
                    evidence_summary="Future t+1s flag",
                    evidence_json={},
                    raw_payload_reference="verifier://future_flag",
                    payload_sha256="c" * 64,
                    retrieved_at_utc=future_t_plus_1s,
                    detection_status="TRIGGERED",
                )
            )

            pre_dates = [date(2025, 3, 6) + timedelta(days=i) for i in range(6)]
            for idx, d in enumerate(pre_dates):
                px = Decimal("100.0") + Decimal(str(idx))
                session.add(
                    EodPrice(
                        entity_id=entity_id,
                        exchange="XNYS",
                        trade_date=d,
                        timestamp=datetime(d.year, d.month, d.day, 20, 0, tzinfo=UTC),
                        open=px,
                        high=px,
                        low=px,
                        close=px,
                        adjusted_close=px,
                        volume=1000,
                        currency="USD",
                        adjustment_method="SPLIT_AND_DIVIDEND_TOTAL_RETURN",
                        source_provider="yfinance",
                        source_record_id=f"px_{entity_id}_{d.isoformat()}",
                        raw_payload_ref="verifier://px",
                        is_missing=False,
                        processing_version="v1",
                    )
                )
            session.add(
                EodPrice(
                    entity_id=entity_id,
                    exchange="XNYS",
                    trade_date=date(2025, 3, 13),
                    timestamp=future_t_plus_1s,
                    open=Decimal("99999.0"),
                    high=Decimal("99999.0"),
                    low=Decimal("99999.0"),
                    close=Decimal("99999.0"),
                    adjusted_close=Decimal("99999.0"),
                    volume=1000,
                    currency="USD",
                    adjustment_method="SPLIT_AND_DIVIDEND_TOTAL_RETURN",
                    source_provider="yfinance",
                    source_record_id=f"px_future_{entity_id}",
                    raw_payload_ref="verifier://px_future",
                    is_missing=False,
                    processing_version="v1",
                )
            )

            upsert_entity_macro_exposures(
                session,
                [
                    MacroExposureRecord(
                        entity_id=entity_id,
                        factor_id="US_VIX",
                        exchange="XNYS",
                        window_sessions=60,
                        as_of_date=date(2025, 3, 13),
                        as_of_utc=anchor_utc - timedelta(days=1),
                        valid_from=anchor_utc - timedelta(days=1),
                        valid_to=OPEN_ENDED_VALID_TO,
                        sample_size=60,
                        rolling_corr=-0.30,
                        rolling_beta=-0.42,
                        beta_std_error=0.10,
                        t_statistic=-4.2,
                        p_value=0.0001,
                        r_squared=0.20,
                        is_significant_5pct=True,
                        exposure_status="COMPUTED",
                        calculation_version=calc_version,
                        computed_at_utc=anchor_utc - timedelta(days=1),
                        lineage_json={"verifier": True},
                    ),
                    MacroExposureRecord(
                        entity_id=entity_id,
                        factor_id="US_10Y_YIELD",
                        exchange="XNYS",
                        window_sessions=60,
                        as_of_date=anchor_date,
                        as_of_utc=future_t_plus_1s,
                        valid_from=future_t_plus_1s,
                        valid_to=OPEN_ENDED_VALID_TO,
                        sample_size=60,
                        rolling_corr=0.80,
                        rolling_beta=9.99,
                        beta_std_error=0.10,
                        t_statistic=10.0,
                        p_value=0.0001,
                        r_squared=0.50,
                        is_significant_5pct=True,
                        exposure_status="COMPUTED",
                        calculation_version=calc_version,
                        computed_at_utc=future_t_plus_1s,
                        lineage_json={"verifier": True},
                    ),
                ],
            )
            session.flush()

            matrix = build_pit_feature_matrix(
                session=session,
                target_name="market_car_t5",
                calculation_version=calc_version,
            )

        assert len(matrix) == 1
        row = matrix[0]
        assert row.features["prior_flag_count"] == 1.0
        assert row.features["prior_high_crit_flags"] == 1.0
        assert row.features["trailing_ret_20d"] == pytest.approx(0.05)
        assert row.features["macro_beta_vix"] == pytest.approx(-0.42)
        assert row.features["macro_beta_rates_missing"] == 1.0
        assert row.features["macro_beta_rates"] == 0.0
        assert row.features_as_of_utc <= row.event_anchor_utc
        assert row.max_source_ts_utc <= row.event_anchor_utc
    finally:
        with test_engine.begin() as conn:
            conn.execute(
                text("DELETE FROM macro_rolling_exposures WHERE entity_id = :eid"),
                {"eid": str(entity_id)},
            )
            conn.execute(
                text("DELETE FROM forensic_flags WHERE entity_id = :eid"),
                {"eid": str(entity_id)},
            )
            conn.execute(
                text("DELETE FROM eod_prices WHERE entity_id = :eid"),
                {"eid": str(entity_id)},
            )
            conn.execute(
                text("DELETE FROM event_study_results WHERE entity_id = :eid"),
                {"eid": str(entity_id)},
            )
            conn.execute(
                text("DELETE FROM filings WHERE entity_id = :eid"),
                {"eid": str(entity_id)},
            )
            conn.execute(
                text("DELETE FROM entities WHERE entity_id = :eid"),
                {"eid": str(entity_id)},
            )


def test_leakage_audit_rejects_future_features_at_t_plus_1s() -> None:
    rows = _make_clean_feature_rows(80)
    config = ValidationConfig(
        run_name="verifier_leakage_unit",
        target_name="market_car_t5",
        horizon_days=5,
        model_family="OLS_LINEAR",
        purge_sessions=30,
        embargo_sessions=30,
        min_train_events=20,
        n_splits=3,
    )
    summary = PurgedWalkForwardValidator().run(rows, config)
    assert summary.leakage_audit.passed is True

    leaked_preds = list(summary.predictions)
    first_pred = leaked_preds[0]
    leaked_preds[0] = PredictionRecord(
        fold_index=first_pred.fold_index,
        event_id=first_pred.event_id,
        entity_id=first_pred.entity_id,
        market=first_pred.market,
        event_anchor_utc=first_pred.event_anchor_utc,
        horizon_days=first_pred.horizon_days,
        y_true=first_pred.y_true,
        y_pred=first_pred.y_pred,
        y_prob=first_pred.y_prob,
        features_as_of_utc=first_pred.event_anchor_utc + timedelta(seconds=1),
        features=first_pred.features,
    )
    pred_audit = run_leakage_audit(config, summary.folds, leaked_preds, rows)
    assert pred_audit.passed is False
    assert any("features_as_of_utc > event_anchor_utc" in msg for msg in pred_audit.failures)

    leaked_rows = list(rows)
    first_row = leaked_rows[0]
    leaked_rows[0] = EventFeatureRow(
        event_id=first_row.event_id,
        entity_id=first_row.entity_id,
        market=first_row.market,
        exchange=first_row.exchange,
        filing_type=first_row.filing_type,
        event_anchor_utc=first_row.event_anchor_utc,
        event_anchor_date=first_row.event_anchor_date,
        horizon_days=first_row.horizon_days,
        target_name=first_row.target_name,
        y_true=first_row.y_true,
        market_car=first_row.market_car,
        result_status=first_row.result_status,
        features_as_of_utc=first_row.event_anchor_utc + timedelta(seconds=1),
        max_source_ts_utc=first_row.event_anchor_utc + timedelta(seconds=1),
        features=first_row.features,
    )
    row_audit = run_leakage_audit(config, summary.folds, summary.predictions, leaked_rows)
    assert row_audit.passed is False
    assert any("future feature timestamps > event_anchor_utc" in msg for msg in row_audit.failures)

    bad_folds: list[FoldResult] = list(summary.folds)
    f0 = bad_folds[0]
    bad_folds[0] = FoldResult(
        fold_index=f0.fold_index,
        train_start_utc=f0.train_start_utc,
        train_end_utc=f0.test_start_utc,
        purge_end_utc=f0.test_start_utc,
        test_start_utc=f0.test_start_utc,
        test_end_utc=f0.test_end_utc,
        n_train_raw=f0.n_train_raw,
        n_purged=0,
        n_train_effective=f0.n_train_raw,
        n_test=f0.n_test,
        metrics=f0.metrics,
        coefficients=f0.coefficients,
    )
    fold_audit = run_leakage_audit(config, bad_folds, summary.predictions, rows)
    assert fold_audit.passed is False

    with pytest.raises(ValueError, match="published_at_utc cannot exceed event_anchor_utc"):
        compute_event_features(
            event_id=uuid4(),
            entity_id=uuid4(),
            market="US",
            exchange="XNYS",
            filing_type="10-K",
            published_at_utc=datetime(2025, 3, 14, 13, 30, 1, tzinfo=UTC),
            event_anchor_utc=datetime(2025, 3, 14, 13, 30, 0, tzinfo=UTC),
            event_anchor_date=date(2025, 3, 14),
            target_name="market_car_t5",
            horizon_days=5,
            market_car=0.01,
            result_status="COMPLETE",
            flags=(),
            prices=(),
            macro_exposures=(),
        )
