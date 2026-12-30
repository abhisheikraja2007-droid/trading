from datetime import UTC, date, datetime, timedelta
from math import isclose
from uuid import UUID, uuid4

import numpy as np
import pytest

from pit_research.phase2.contracts import ValidationConfig
from pit_research.predictive import (
    FEATURE_COLUMNS,
    EventFeatureRow,
    PurgedWalkForwardValidator,
    add_trading_sessions_utc,
    compute_event_features,
    run_leakage_audit,
    subtract_trading_sessions_utc,
)
from pit_research.predictive.features import FlagInput, MacroExposureInput, PriceInput


def _make_trading_dates(start_d: date, count: int) -> list[date]:
    dates: list[date] = []
    curr = start_d
    while len(dates) < count:
        if curr.weekday() < 5:
            dates.append(curr)
        curr += timedelta(days=1)
    return dates


def _make_synthetic_feature_rows(
    n_events: int,
    target_name: str,
    seed: int = 42,
    start_date: date = date(2022, 1, 3),
    quasi_separated: bool = False,
) -> list[EventFeatureRow]:
    rng = np.random.default_rng(seed)
    trading_dates = _make_trading_dates(start_date, n_events * 2 + 20)
    horizon_days = 5 if target_name.endswith("t5") else 30
    rows: list[EventFeatureRow] = []

    for i in range(n_events):
        td = trading_dates[i * 2]
        anchor_utc = datetime(td.year, td.month, td.day, 14, 30, tzinfo=UTC)
        as_of_utc = anchor_utc - timedelta(hours=12)

        x1 = float(rng.normal(0.0, 1.0))
        x2 = float(rng.normal(0.0, 1.0))
        x3 = float(rng.normal(0.0, 1.0))

        if quasi_separated:
            linear_signal = 12.0 * x1 - 10.0 * x2
            market_car = float(linear_signal + rng.normal(0.0, 0.05))
        else:
            linear_signal = 0.04 * x1 - 0.03 * x2 + 0.02 * x3
            market_car = float(linear_signal + rng.normal(0.0, 0.015))

        if target_name in ("market_car_t5", "market_car_t30"):
            y_true: float | None = market_car
        else:
            y_true = 1.0 if market_car > 0.0 else 0.0

        features = {col: 0.0 for col in FEATURE_COLUMNS}
        features["prior_flag_count"] = x1
        features["trailing_ret_20d"] = x2
        features["macro_beta_mkt"] = x3
        features["is_us_market"] = 1.0
        features["is_periodic_10k_10q"] = 1.0 if i % 2 == 0 else 0.0

        rows.append(
            EventFeatureRow(
                event_id=uuid4(),
                entity_id=uuid4(),
                market="US",
                exchange="XNYS",
                filing_type="10-K" if i % 2 == 0 else "8-K",
                event_anchor_utc=anchor_utc,
                event_anchor_date=td,
                horizon_days=horizon_days,
                target_name=target_name,
                y_true=y_true,
                market_car=market_car,
                result_status="COMPLETE",
                features_as_of_utc=as_of_utc,
                max_source_ts_utc=as_of_utc,
                features=features,
            )
        )
    return rows


def test_compute_event_features_pit_isolation_and_missing_targets() -> None:
    entity_id = uuid4()
    event_id = uuid4()
    anchor_date = date(2024, 3, 15)
    anchor_utc = datetime(2024, 3, 15, 13, 30, tzinfo=UTC)
    pub_utc = datetime(2024, 3, 14, 21, 0, tzinfo=UTC)

    flags = [
        FlagInput(
            entity_id=entity_id,
            filing_id=uuid4(),
            severity="HIGH",
            detection_status="TRIGGERED",
            next_exec_session_open_utc=datetime(2024, 2, 10, 14, 30, tzinfo=UTC),
        ),
        FlagInput(
            entity_id=entity_id,
            filing_id=event_id,
            severity="LOW",
            detection_status="TRIGGERED",
            next_exec_session_open_utc=anchor_utc,
        ),
        FlagInput(
            entity_id=entity_id,
            filing_id=uuid4(),
            severity="CRITICAL",
            detection_status="CLEARED",
            next_exec_session_open_utc=datetime(2024, 2, 15, 14, 30, tzinfo=UTC),
        ),
        FlagInput(
            entity_id=entity_id,
            filing_id=uuid4(),
            severity="CRITICAL",
            detection_status="TRIGGERED",
            next_exec_session_open_utc=anchor_utc + timedelta(days=1),
        ),
    ]

    pre_dates = _make_trading_dates(date(2024, 2, 1), 21)
    prices = [
        PriceInput(
            entity_id=entity_id,
            exchange="XNYS",
            trade_date=d,
            timestamp_utc=datetime(d.year, d.month, d.day, 21, 0, tzinfo=UTC),
            adjustment_method="SPLIT_AND_DIVIDEND_TOTAL_RETURN",
            close=100.0 + idx,
            adjusted_close=100.0 * (1.01**idx),
            is_missing=False,
        )
        for idx, d in enumerate(pre_dates)
    ]
    prices.append(
        PriceInput(
            entity_id=entity_id,
            exchange="XNYS",
            trade_date=anchor_date,
            timestamp_utc=datetime(anchor_date.year, anchor_date.month, anchor_date.day, 20, 0, tzinfo=UTC),
            adjustment_method="SPLIT_AND_DIVIDEND_TOTAL_RETURN",
            close=999.0,
            adjusted_close=999.0,
            is_missing=False,
        )
    )

    macro_exposures = [
        MacroExposureInput(
            entity_id=entity_id,
            factor_id="US_VIX",
            window_sessions=60,
            as_of_utc=datetime(2024, 3, 14, 21, 0, tzinfo=UTC),
            valid_from=datetime(2024, 3, 14, 21, 0, tzinfo=UTC),
            valid_to=datetime(9999, 12, 31, 23, 59, 59, 999999, tzinfo=UTC),
            rolling_beta=-0.35,
            exposure_status="COMPUTED",
        ),
        MacroExposureInput(
            entity_id=entity_id,
            factor_id="US_MKT_SP500",
            window_sessions=60,
            as_of_utc=datetime(2024, 3, 16, 21, 0, tzinfo=UTC),
            valid_from=datetime(2024, 3, 16, 21, 0, tzinfo=UTC),
            valid_to=datetime(9999, 12, 31, 23, 59, 59, 999999, tzinfo=UTC),
            rolling_beta=1.25,
            exposure_status="COMPUTED",
        ),
    ]

    row = compute_event_features(
        event_id=event_id,
        entity_id=entity_id,
        market="US",
        exchange="XNYS",
        filing_type="10-Q",
        published_at_utc=pub_utc,
        event_anchor_utc=anchor_utc,
        event_anchor_date=anchor_date,
        target_name="market_car_t5",
        horizon_days=5,
        market_car=None,
        result_status="INCOMPLETE",
        flags=flags,
        prices=prices,
        macro_exposures=macro_exposures,
    )

    assert row.y_true is None
    assert row.features_as_of_utc <= row.event_anchor_utc
    assert row.max_source_ts_utc <= row.event_anchor_utc
    assert row.features["prior_flag_count"] == 2.0
    assert row.features["prior_high_crit_flags"] == 1.0
    assert row.features["trailing_price_missing"] == 0.0
    assert isclose(row.features["trailing_ret_20d"], (1.01**20) - 1.0, rel_tol=1e-9)
    assert isclose(row.features["trailing_vol_20d"], 0.0, abs_tol=1e-12)
    assert row.features["macro_beta_vix"] == -0.35
    assert row.features["macro_beta_vix_missing"] == 0.0
    assert row.features["macro_beta_mkt"] == 0.0
    assert row.features["macro_beta_mkt_missing"] == 1.0
    assert row.features["macro_beta_rates_missing"] == 1.0
    assert row.features["is_us_market"] == 1.0
    assert row.features["is_periodic_10k_10q"] == 1.0


def test_exact_purging_and_embargo_exclusions() -> None:
    rows = _make_synthetic_feature_rows(n_events=180, target_name="market_car_t5", seed=7)
    config = ValidationConfig(
        run_name="purge_test",
        target_name="market_car_t5",
        horizon_days=5,
        model_family="OLS_LINEAR",
        purge_sessions=30,
        embargo_sessions=30,
        min_train_events=40,
        n_splits=3,
    )
    validator = PurgedWalkForwardValidator()
    summary = validator.run(rows, config)

    assert summary.leakage_audit.passed is True
    assert len(summary.folds) == 3

    buffer_sessions = config.purge_sessions + config.embargo_sessions
    for fold in summary.folds:
        assert (
            fold.train_start_utc
            < fold.train_end_utc
            <= fold.purge_end_utc
            <= fold.test_start_utc
            < fold.test_end_utc
        )
        expected_cutoff = subtract_trading_sessions_utc(fold.test_start_utc, buffer_sessions)
        assert fold.train_end_utc <= expected_cutoff
        assert add_trading_sessions_utc(fold.train_end_utc, config.horizon_days) <= fold.test_start_utc

        raw_pre_test = [r for r in rows if r.event_anchor_utc < fold.test_start_utc]
        expected_effective = [
            r
            for r in raw_pre_test
            if r.event_anchor_utc <= expected_cutoff
            and add_trading_sessions_utc(r.event_anchor_utc, config.horizon_days) <= fold.test_start_utc
        ]
        assert fold.n_train_raw == len(raw_pre_test)
        assert fold.n_train_effective == len(expected_effective)
        assert fold.n_purged == len(raw_pre_test) - len(expected_effective)
        assert fold.n_purged > 0


def test_scaler_isolation_from_test_outliers() -> None:
    base_rows = _make_synthetic_feature_rows(n_events=160, target_name="market_car_t5", seed=19)
    perturbed_rows = [row.model_copy(deep=True) for row in base_rows]
    last_row = perturbed_rows[-1]
    extreme_features = dict(last_row.features)
    extreme_features["prior_flag_count"] = 1e6
    extreme_features["trailing_ret_20d"] = -5e5
    perturbed_rows[-1] = last_row.model_copy(update={"features": extreme_features})

    config = ValidationConfig(
        run_name="scaler_isolation",
        target_name="market_car_t5",
        horizon_days=5,
        model_family="OLS_LINEAR",
        purge_sessions=30,
        embargo_sessions=30,
        min_train_events=40,
        n_splits=3,
    )
    validator = PurgedWalkForwardValidator()
    summary_base = validator.run(base_rows, config)
    summary_perturbed = validator.run(perturbed_rows, config)

    for fold_b, fold_p in zip(summary_base.folds, summary_perturbed.folds, strict=True):
        assert fold_b.coefficients == pytest.approx(fold_p.coefficients, rel=1e-12, abs=1e-12)

    for pred_b, pred_p in zip(summary_base.predictions[:-1], summary_perturbed.predictions[:-1], strict=True):
        assert pred_b.event_id == pred_p.event_id
        assert isclose(pred_b.y_pred, pred_p.y_pred, rel_tol=1e-12, abs_tol=1e-12)


def test_ols_walk_forward_oos_metrics_and_missing_test_target() -> None:
    rows = _make_synthetic_feature_rows(n_events=180, target_name="market_car_t5", seed=101)
    rows[-1] = rows[-1].model_copy(update={"y_true": None, "market_car": None, "result_status": "INCOMPLETE"})

    config = ValidationConfig(
        run_name="ols_stationary",
        target_name="market_car_t5",
        horizon_days=5,
        model_family="OLS_LINEAR",
        purge_sessions=30,
        embargo_sessions=30,
        min_train_events=40,
        n_splits=3,
    )
    summary = PurgedWalkForwardValidator().run(rows, config)

    assert summary.leakage_audit.passed is True
    assert summary.predictions[-1].y_true is None
    assert summary.overall_metrics["n_test"] == float(len(summary.predictions) - 1)
    assert summary.overall_metrics["rmse"] is not None and summary.overall_metrics["rmse"] > 0.0
    assert summary.overall_metrics["mae"] is not None and summary.overall_metrics["mae"] > 0.0
    assert summary.overall_metrics["r2_oos"] is not None and summary.overall_metrics["r2_oos"] > 0.5
    assert summary.overall_metrics["pearson_ic"] is not None and summary.overall_metrics["pearson_ic"] > 0.7
    assert summary.overall_metrics["spearman_ic"] is not None and summary.overall_metrics["spearman_ic"] > 0.7


@pytest.mark.parametrize("quasi_separated", [False, True])
def test_logit_walk_forward_oos_metrics(quasi_separated: bool) -> None:
    rows = _make_synthetic_feature_rows(
        n_events=180,
        target_name="dir_t30",
        seed=202,
        quasi_separated=quasi_separated,
    )
    config = ValidationConfig(
        run_name=f"logit_sep_{quasi_separated}",
        target_name="dir_t30",
        horizon_days=30,
        model_family="LOGIT_BINARY",
        purge_sessions=30,
        embargo_sessions=30,
        min_train_events=40,
        n_splits=3,
    )
    summary = PurgedWalkForwardValidator().run(rows, config)

    assert summary.leakage_audit.passed is True
    for pred in summary.predictions:
        assert pred.y_prob is not None
        assert 0.0 <= pred.y_prob <= 1.0
        assert pred.y_pred in (0.0, 1.0)

    assert summary.overall_metrics["accuracy"] is not None and summary.overall_metrics["accuracy"] > 0.75
    assert (
        summary.overall_metrics["balanced_accuracy"] is not None
        and summary.overall_metrics["balanced_accuracy"] > 0.75
    )
    assert summary.overall_metrics["auroc"] is not None and summary.overall_metrics["auroc"] > 0.80
    assert summary.overall_metrics["log_loss"] is not None and summary.overall_metrics["log_loss"] < 0.55
    assert summary.overall_metrics["brier_score"] is not None and summary.overall_metrics["brier_score"] < 0.20


def test_leakage_audit_fails_on_insufficient_purge_or_embargo() -> None:
    rows = _make_synthetic_feature_rows(n_events=180, target_name="market_car_t30", seed=33)
    valid_config = ValidationConfig(
        run_name="valid_base",
        target_name="market_car_t30",
        horizon_days=30,
        model_family="OLS_LINEAR",
        purge_sessions=30,
        embargo_sessions=30,
        min_train_events=40,
        n_splits=3,
    )
    summary = PurgedWalkForwardValidator().run(rows, valid_config)
    assert summary.leakage_audit.passed is True

    short_purge_cfg = valid_config.model_copy(update={"purge_sessions": 10})
    report_short_purge = run_leakage_audit(short_purge_cfg, summary.folds, summary.predictions, rows)
    assert report_short_purge.passed is False
    assert any("purge_sessions" in msg for msg in report_short_purge.failures)

    short_embargo_cfg = valid_config.model_copy(update={"embargo_sessions": 15})
    report_short_embargo = run_leakage_audit(short_embargo_cfg, summary.folds, summary.predictions, rows)
    assert report_short_embargo.passed is False
    assert any("embargo_sessions" in msg for msg in report_short_embargo.failures)


def test_leakage_audit_fails_on_future_feature_timestamps() -> None:
    rows = _make_synthetic_feature_rows(n_events=160, target_name="market_car_t5", seed=55)
    config = ValidationConfig(
        run_name="future_ts_test",
        target_name="market_car_t5",
        horizon_days=5,
        model_family="OLS_LINEAR",
        purge_sessions=30,
        embargo_sessions=30,
        min_train_events=40,
        n_splits=3,
    )
    summary = PurgedWalkForwardValidator().run(rows, config)
    assert summary.leakage_audit.passed is True

    leaked_preds = list(summary.predictions)
    leaked_preds[0] = leaked_preds[0].model_copy(
        update={"features_as_of_utc": leaked_preds[0].event_anchor_utc + timedelta(minutes=1)}
    )
    report_pred_leak = run_leakage_audit(config, summary.folds, leaked_preds, rows)
    assert report_pred_leak.passed is False
    assert any("features_as_of_utc > event_anchor_utc" in msg for msg in report_pred_leak.failures)

    leaked_rows = list(rows)
    leaked_rows[0] = leaked_rows[0].model_copy(
        update={"features_as_of_utc": leaked_rows[0].event_anchor_utc + timedelta(seconds=1)}
    )
    report_row_leak = run_leakage_audit(config, summary.folds, summary.predictions, leaked_rows)
    assert report_row_leak.passed is False
    assert any("future feature timestamps" in msg for msg in report_row_leak.failures)


def test_leakage_audit_fails_on_purge_boundary_violation_and_event_overlap() -> None:
    rows = _make_synthetic_feature_rows(n_events=160, target_name="market_car_t5", seed=77)
    config = ValidationConfig(
        run_name="boundary_test",
        target_name="market_car_t5",
        horizon_days=5,
        model_family="OLS_LINEAR",
        purge_sessions=30,
        embargo_sessions=30,
        min_train_events=40,
        n_splits=3,
    )
    summary = PurgedWalkForwardValidator().run(rows, config)
    assert summary.leakage_audit.passed is True

    bad_folds = list(summary.folds)
    bad_folds[0] = bad_folds[0].model_copy(
        update={
            "train_end_utc": bad_folds[0].test_start_utc - timedelta(days=2),
            "purge_end_utc": bad_folds[0].test_start_utc - timedelta(days=1),
            "n_purged": 0,
        }
    )
    report_boundary = run_leakage_audit(config, bad_folds, summary.predictions, rows)
    assert report_boundary.passed is False
    assert any("purge+embargo cutoff" in msg for msg in report_boundary.failures)

    first_test_pred = next(p for p in summary.predictions if p.fold_index == 0)
    overlapping_train: dict[int, list[EventFeatureRow]] = {
        0: [
            next(r for r in rows if r.event_id == first_test_pred.event_id),
        ]
    }
    report_overlap = run_leakage_audit(
        config,
        summary.folds,
        summary.predictions,
        rows,
        fold_train_events=overlapping_train,
    )
    assert report_overlap.passed is False
    assert any("overlapping train/test event_ids" in msg for msg in report_overlap.failures)


def test_leakage_audit_fails_on_horizon_exceeding_purge() -> None:
    rows = _make_synthetic_feature_rows(n_events=180, target_name="market_car_t30", seed=99)
    config = ValidationConfig(
        run_name="horizon_gt_purge",
        target_name="market_car_t30",
        horizon_days=45,
        model_family="OLS_LINEAR",
        purge_sessions=30,
        embargo_sessions=30,
        min_train_events=40,
        n_splits=3,
    )
    summary = PurgedWalkForwardValidator().run(rows, config)
    assert summary.leakage_audit.passed is False
    assert any("horizon_days=45" in msg for msg in summary.leakage_audit.failures)
    assert isinstance(summary.run_id, UUID)
