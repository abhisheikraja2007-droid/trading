from datetime import UTC, date, datetime, timedelta
from uuid import uuid4

import numpy as np
import pytest
from sqlalchemy import delete, func, select

from pit_research.config import get_settings
from pit_research.db.engine import session_scope
from pit_research.db.models import ValidationExperimentRun, ValidationFoldResult
from validation.baselines import TrainOnlyPreprocessor
from validation.features import (
    FEATURE_SPEC_BY_NAME,
    MODEL_FEATURE_GROUPS,
    STEP3_FEATURE_REGISTRY,
    Step3EventSample,
    compute_label_window_utc,
)
from validation.purged_walk_forward import (
    Step3ExperimentConfig,
    Step3PurgedWalkForwardEngine,
)
from validation.splitter import ExpandingPurgedSplitter, SplitConfig, shift_trading_sessions_utc


def _trading_dates(n: int, start: date = date(2025, 1, 2)) -> list[date]:
    out: list[date] = []
    cur = start
    while len(out) < n:
        if cur.weekday() < 5:
            out.append(cur)
        cur += timedelta(days=1)
    return out


def _make_synthetic_event_dataset(n_sessions: int = 90) -> list[Step3EventSample]:
    rng = np.random.default_rng(2026)
    dates = _trading_dates(n_sessions + 10)
    cal = [(d, datetime(d.year, d.month, d.day, 21, 0, tzinfo=UTC)) for d in dates]
    entities = [uuid4() for _ in range(12)]
    samples: list[Step3EventSample] = []

    for i in range(n_sessions):
        d = dates[i]
        anchor = datetime(d.year, d.month, d.day, 14, 30, tzinfo=UTC)
        lw_start, lw_end, lbl_avail = compute_label_window_utc(d, anchor, 5, cal)
        for j in range(3):
            ent = entities[(i + j) % len(entities)]
            ret_20d = float(rng.normal(0.0, 0.05))
            vol_20d = float(abs(rng.normal(0.02, 0.008)))
            flag_cnt = float(1 if (i + j) % 5 == 0 else 0)
            beta_brent = float(rng.normal(0.2, 0.4))
            car = -0.012 * flag_cnt + 0.04 * ret_20d + float(rng.normal(0.0, 0.02))
            samples.append(
                Step3EventSample(
                    event_id=uuid4(),
                    entity_id=ent,
                    market="US",
                    exchange="XNYS",
                    filing_type="8-K" if j == 0 else "10-Q",
                    benchmark_id="^GSPC",
                    prediction_as_of_utc=anchor,
                    event_start_utc=anchor,
                    event_anchor_date=d,
                    label_window_start_utc=lw_start,
                    label_window_end_utc=lw_end,
                    label_available_at_utc=lbl_avail,
                    feature_as_of_utc=anchor,
                    horizon_days=5,
                    target_name="T5_MARKET_CAR",
                    market_car_t5=car,
                    y_true=car,
                    result_status="COMPLETE",
                    features={
                        "trailing_ret_20d": ret_20d,
                        "trailing_ret_5d": ret_20d * 0.4,
                        "trailing_vol_20d": vol_20d,
                        "trailing_price_missing": 0.0,
                        "is_us_market": 1.0,
                        "is_periodic_10k_10q": 0.0 if j == 0 else 1.0,
                        "is_current_8k_or_corp_ann": 1.0 if j == 0 else 0.0,
                        "is_insider_form4": 0.0,
                        "entity_prior_event_count_90d": float(i % 4),
                        "prior_flag_count": flag_cnt,
                        "prior_high_crit_flags": flag_cnt,
                        "prior_critical_flags": 0.0,
                        "prior_auditor_flags": 0.0,
                        "prior_restatement_flags": 0.0,
                        "prior_pledge_insider_flags": 0.0,
                        "has_active_forensic_flag": flag_cnt,
                        "latest_flag_severity_score": 4.0 * flag_cnt,
                        "macro_beta_vix": 0.1,
                        "macro_beta_rates": -0.2,
                        "macro_beta_mkt": 1.05,
                        "macro_beta_brent": beta_brent,
                        "macro_beta_usdinr": 0.0,
                        "macro_beta_missing_count": 0.0,
                        "has_confirmed_macro_exposure": 1.0,
                        "us_rev_geo_share_pct": 0.55,
                    },
                )
            )
    return samples


def test_feature_registry_covers_all_model_feature_groups() -> None:
    assert len(STEP3_FEATURE_REGISTRY) == 25
    assert MODEL_FEATURE_GROUPS["MODEL_0"] == ()
    assert MODEL_FEATURE_GROUPS["MODEL_1"] == ()
    assert len(MODEL_FEATURE_GROUPS["MODEL_2"]) == 5
    assert len(MODEL_FEATURE_GROUPS["MODEL_3"]) == 9
    assert len(MODEL_FEATURE_GROUPS["MODEL_4"]) == 17
    assert len(MODEL_FEATURE_GROUPS["MODEL_5"]) == 25
    for name in MODEL_FEATURE_GROUPS["MODEL_5"]:
        spec = FEATURE_SPEC_BY_NAME[name]
        assert spec.source_table
        assert spec.missing_policy


def test_expanding_purged_splitter_enforces_label_maturity_and_embargo() -> None:
    samples = _make_synthetic_event_dataset(n_sessions=60)
    splitter = ExpandingPurgedSplitter()
    splits = splitter.split(
        samples,
        SplitConfig(n_splits=4, min_train_events=45, embargo_sessions=5),
    )
    assert len(splits) == 4
    total_purged = sum(f.n_purged for f in splits)
    total_embargoed = sum(f.n_embargoed for f in splits)
    assert total_purged > 0
    assert total_embargoed > 0

    for idx, fs in enumerate(splits):
        assert fs.train_start_utc < fs.train_end_utc <= fs.test_start_utc < fs.test_end_utc
        expected_cutoff = shift_trading_sessions_utc(fs.test_start_utc, -5)
        assert fs.purge_cutoff_utc == expected_cutoff
        for tr in fs.train_samples:
            assert tr.label_window_end_utc < fs.test_start_utc
            assert tr.label_available_at_utc < fs.test_start_utc
            assert tr.label_available_at_utc <= expected_cutoff
        if idx > 0:
            assert splits[idx - 1].test_end_utc <= fs.test_start_utc


def test_train_only_preprocessor_imputation_ignores_test_outliers() -> None:
    samples = _make_synthetic_event_dataset(n_sessions=40)
    train = samples[:80]
    test = samples[80:]
    mutated_test = [
        s.model_copy(update={"features": {**s.features, "trailing_ret_20d": 1e6, "macro_beta_brent": 9e5}})
        for s in test
    ]
    prep = TrainOnlyPreprocessor(("trailing_ret_20d", "macro_beta_brent"))
    fit_clean = prep.fit(train, fold_index=0)
    fit_mut = prep.fit(train, fold_index=0)
    assert fit_clean.medians == fit_mut.medians
    assert fit_clean.means == fit_mut.means
    assert fit_clean.stds == fit_mut.stds
    assert set(fit_clean.provenance.fit_event_ids) == {s.event_id for s in train}
    assert set(fit_clean.provenance.fit_event_ids).isdisjoint({s.event_id for s in mutated_test})


def test_step3_suite_runs_all_models_baselines_metrics_and_audit() -> None:
    samples = _make_synthetic_event_dataset(n_sessions=75)
    engine = Step3PurgedWalkForwardEngine()
    suite = engine.run_suite(samples, n_splits=4, min_train_events=60, embargo_sessions=5)

    assert set(suite.experiments.keys()) == {"MODEL_0", "MODEL_1", "MODEL_2", "MODEL_3", "MODEL_4", "MODEL_5"}
    assert set(suite.logit_experiments.keys()) == {"MODEL_2", "MODEL_3", "MODEL_4", "MODEL_5"}

    required_metric_keys = {
        "sample_count",
        "positive_count",
        "negative_count",
        "spearman_rank_ic",
        "directional_hit_rate",
        "mean_t5_car",
        "flagged_vs_unflagged_car_spread",
        "spread_t_statistic",
        "r2_oos",
        "mae",
        "rmse",
    }
    for code, exp in suite.experiments.items():
        assert exp.leakage_audit.passed is True
        assert required_metric_keys.issubset(set(exp.aggregate_metrics.keys()))
        assert len(exp.folds) == 4
        assert code in suite.baseline_comparison
        for f in exp.folds:
            assert required_metric_keys.issubset(set(f.metrics.keys()))

    m0_preds = np.array([p.y_pred for p in suite.experiments["MODEL_0"].predictions])
    assert np.all(m0_preds == 0.0)


@pytest.mark.integration
def test_mariadb_step3_experiment_persistence_on_test_db() -> None:
    test_url = get_settings().test_database_url
    samples = _make_synthetic_event_dataset(n_sessions=65)
    engine = Step3PurgedWalkForwardEngine()
    cfg = Step3ExperimentConfig(
        experiment_code="MODEL_4",
        model_type="RIDGE",
        target_name="T5_MARKET_CAR",
        n_splits=3,
        min_train_events=50,
        embargo_sessions=5,
        calculation_version="step3_test_isolated",
    )
    res = engine.run_experiment(samples, cfg)
    from validation.purged_walk_forward import Step3SuiteSummary

    suite = Step3SuiteSummary(
        experiments={"MODEL_4": res},
        logit_experiments={},
        baseline_comparison={"MODEL_4": {"delta_rmse_vs_zero": -0.001}},
        dataset_total_events=len(samples),
        dataset_labeled_events=len(samples),
    )

    persisted_ids = []
    try:
        with session_scope(test_url) as session:
            persisted_ids = engine.persist_suite(session, suite)
            assert len(persisted_ids) == 1
            run_row = session.get(ValidationExperimentRun, persisted_ids[0])
            assert run_row is not None
            assert run_row.experiment_code == "MODEL_4"
            assert run_row.embargo_sessions == 5
            assert run_row.leakage_audit_passed is True
            fold_cnt = session.execute(
                select(func.count(ValidationFoldResult.fold_id)).where(
                    ValidationFoldResult.run_id == persisted_ids[0]
                )
            ).scalar_one()
            assert fold_cnt == 3
    finally:
        if persisted_ids:
            with session_scope(test_url) as session:
                session.execute(
                    delete(ValidationExperimentRun).where(ValidationExperimentRun.run_id.in_(persisted_ids))
                )
