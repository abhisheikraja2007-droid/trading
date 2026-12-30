from datetime import UTC, date, datetime, timedelta
from math import isnan
from uuid import uuid4

import numpy as np
import pytest

from validation.baselines import TrainOnlyPreprocessor
from validation.features import (
    FeatureSourceRecord,
    Step3EventSample,
    Step3FlagInput,
    Step3HypothesisInput,
    Step3PriceInput,
    Step3PriorFilingInput,
    Step3RollingMacroInput,
    compute_label_window_utc,
    compute_step3_event_sample,
)
from validation.leakage_guard import (
    LeakageViolationError,
    PreprocessorFitProvenance,
    audit_walk_forward_folds,
    filter_contaminated_samples,
)
from validation.purged_walk_forward import Step3ExperimentConfig, Step3PurgedWalkForwardEngine
from validation.splitter import ExpandingPurgedSplitter, SplitConfig


def _session_dates(n: int = 80, start: date = date(2025, 1, 2)) -> list[date]:
    out: list[date] = []
    cur = start
    while len(out) < n:
        if cur.weekday() < 5:
            out.append(cur)
        cur += timedelta(days=1)
    return out


def _base_price_history(entity_id, dates: list[date], base_px: float = 100.0) -> list[Step3PriceInput]:
    bars: list[Step3PriceInput] = []
    px = base_px
    for idx, d in enumerate(dates):
        px = px * (1.0 + (0.004 if idx % 2 == 0 else -0.002))
        bars.append(
            Step3PriceInput(
                entity_id=entity_id,
                exchange="XNYS",
                trade_date=d,
                timestamp_utc=datetime(d.year, d.month, d.day, 21, 0, tzinfo=UTC),
                adjustment_method="SPLIT_AND_DIVIDEND_TOTAL_RETURN",
                close=px,
                adjusted_close=px,
                is_missing=False,
                source_record_id=f"px_{d.isoformat()}",
            )
        )
    return bars


def _clean_sample_series(n_days: int = 50) -> list[Step3EventSample]:
    rng = np.random.default_rng(77)
    dates = _session_dates(n_days + 10)
    cal = [(d, datetime(d.year, d.month, d.day, 21, 0, tzinfo=UTC)) for d in dates]
    ent = uuid4()
    samples: list[Step3EventSample] = []
    for i in range(22, n_days + 10):
        if i >= len(dates) - 6:
            break
        d = dates[i]
        anchor = datetime(d.year, d.month, d.day, 14, 30, tzinfo=UTC)
        lw_s, lw_e, lbl_a = compute_label_window_utc(d, anchor, 5, cal)
        for k in range(3):
            ret = float(rng.normal(0.0, 0.03))
            car = 0.05 * ret + float(rng.normal(0.0, 0.015))
            samples.append(
                Step3EventSample(
                    event_id=uuid4(),
                    entity_id=ent,
                    market="US",
                    exchange="XNYS",
                    filing_type="8-K" if k == 0 else "10-Q",
                    benchmark_id="^GSPC",
                    prediction_as_of_utc=anchor,
                    event_start_utc=anchor,
                    event_anchor_date=d,
                    label_window_start_utc=lw_s,
                    label_window_end_utc=lw_e,
                    label_available_at_utc=lbl_a,
                    feature_as_of_utc=anchor,
                    market_car_t5=car,
                    y_true=car,
                    result_status="COMPLETE",
                    features={
                        "trailing_ret_20d": ret,
                        "trailing_ret_5d": ret * 0.5,
                        "trailing_vol_20d": 0.02,
                        "trailing_price_missing": 0.0,
                        "is_us_market": 1.0,
                        "is_periodic_10k_10q": 0.0 if k == 0 else 1.0,
                        "is_current_8k_or_corp_ann": 1.0 if k == 0 else 0.0,
                        "is_insider_form4": 0.0,
                        "entity_prior_event_count_90d": float(i % 5),
                        "prior_flag_count": float(k == 2),
                        "prior_high_crit_flags": float(k == 2),
                        "prior_critical_flags": 0.0,
                        "prior_auditor_flags": 0.0,
                        "prior_restatement_flags": 0.0,
                        "prior_pledge_insider_flags": 0.0,
                        "has_active_forensic_flag": float(k == 2),
                        "latest_flag_severity_score": 4.0 if k == 2 else 0.0,
                        "macro_beta_vix": -0.1,
                        "macro_beta_rates": 0.05,
                        "macro_beta_mkt": 1.1,
                        "macro_beta_brent": 0.3,
                        "macro_beta_usdinr": 0.0,
                        "macro_beta_missing_count": 0.0,
                        "has_confirmed_macro_exposure": 1.0,
                        "us_rev_geo_share_pct": 0.5,
                    },
                )
            )
    return samples


def test_trap_1_to_4_and_6_future_records_cannot_contaminate_earlier_features() -> None:
    dates = _session_dates(45)
    cal = [(d, datetime(d.year, d.month, d.day, 21, 0, tzinfo=UTC)) for d in dates]
    ent = uuid4()
    ev_id = uuid4()
    ev_date = dates[25]
    pub_utc = datetime(ev_date.year, ev_date.month, ev_date.day, 14, 0, tzinfo=UTC)
    anchor_utc = datetime(ev_date.year, ev_date.month, ev_date.day, 14, 30, tzinfo=UTC)
    lw_s, lw_e, lbl_a = compute_label_window_utc(ev_date, anchor_utc, 5, cal)

    base_prices = _base_price_history(ent, dates[:25])
    base_prior_filings = [
        Step3PriorFilingInput(
            filing_id=uuid4(),
            entity_id=ent,
            filing_type="10-Q",
            published_at_utc=pub_utc - timedelta(days=20),
        )
    ]
    base_flags = [
        Step3FlagInput(
            flag_id=uuid4(),
            entity_id=ent,
            category="AUDITOR",
            severity="HIGH",
            severity_score=4.0,
            detection_status="TRIGGERED",
            next_exec_session_open_utc=anchor_utc - timedelta(days=5),
            published_at_utc=pub_utc - timedelta(days=6),
        )
    ]
    base_macro = [
        Step3RollingMacroInput(
            exposure_id=uuid4(),
            entity_id=ent,
            factor_code="BRENT_CRUDE",
            window_sessions=60,
            as_of_utc=anchor_utc - timedelta(days=1),
            valid_from=anchor_utc - timedelta(days=30),
            valid_to=datetime(9999, 12, 31, 23, 59, 59, 999999, tzinfo=UTC),
            rolling_beta=0.35,
            exposure_status="COMPUTED",
        )
    ]
    base_hyp = [
        Step3HypothesisInput(
            exposure_id=uuid4(),
            entity_id=ent,
            factor_code="US_REVENUE_GEO_SHARE",
            valid_from=anchor_utc - timedelta(days=10),
            valid_to=datetime(9999, 12, 31, 23, 59, 59, 999999, tzinfo=UTC),
            evidence_published_at_utc=anchor_utc - timedelta(days=10),
            revenue_share_pct=48.0,
            hypothesis_status="CONFIRMED",
        )
    ]

    clean = compute_step3_event_sample(
        event_id=ev_id,
        entity_id=ent,
        market="US",
        exchange="XNYS",
        filing_type="10-K",
        benchmark_id="^GSPC",
        published_at_utc=pub_utc,
        event_anchor_utc=anchor_utc,
        event_anchor_date=ev_date,
        label_window_start_utc=lw_s,
        label_window_end_utc=lw_e,
        label_available_at_utc=lbl_a,
        horizon_days=5,
        target_name="T5_MARKET_CAR",
        market_car_t5=0.015,
        result_status="COMPLETE",
        corporate_action_in_window=False,
        missing_price_data=False,
        missing_benchmark_data=False,
        prices=base_prices,
        flags=base_flags,
        rolling_macros=base_macro,
        macro_hypotheses=base_hyp,
        prior_filings=base_prior_filings,
    )

    future_ts = anchor_utc + timedelta(days=3)
    future_form4_flag = Step3FlagInput(
        flag_id=uuid4(),
        entity_id=ent,
        category="INSIDER_PLEDGE",
        severity="CRITICAL",
        severity_score=5.0,
        detection_status="TRIGGERED",
        next_exec_session_open_utc=future_ts,
        published_at_utc=future_ts,
    )
    future_filing = Step3PriorFilingInput(
        filing_id=uuid4(),
        entity_id=ent,
        filing_type="10-K/A",
        published_at_utc=future_ts,
    )
    future_form4_filing = Step3PriorFilingInput(
        filing_id=uuid4(),
        entity_id=ent,
        filing_type="4",
        published_at_utc=anchor_utc + timedelta(hours=2),
    )
    future_prices = [
        *_base_price_history(ent, dates[:25]),
        *_base_price_history(ent, dates[25:35], base_px=999.0),
    ]
    future_macro = [
        *base_macro,
        Step3RollingMacroInput(
            exposure_id=uuid4(),
            entity_id=ent,
            factor_code="BRENT_CRUDE",
            window_sessions=60,
            as_of_utc=future_ts,
            valid_from=future_ts,
            valid_to=datetime(9999, 12, 31, 23, 59, 59, 999999, tzinfo=UTC),
            rolling_beta=-9.9,
            exposure_status="COMPUTED",
        ),
    ]
    future_hyp = [
        *base_hyp,
        Step3HypothesisInput(
            exposure_id=uuid4(),
            entity_id=ent,
            factor_code="US_REVENUE_GEO_SHARE",
            valid_from=future_ts,
            valid_to=datetime(9999, 12, 31, 23, 59, 59, 999999, tzinfo=UTC),
            evidence_published_at_utc=future_ts,
            revenue_share_pct=99.0,
            hypothesis_status="CONFIRMED",
        ),
    ]

    with_future = compute_step3_event_sample(
        event_id=ev_id,
        entity_id=ent,
        market="US",
        exchange="XNYS",
        filing_type="10-K",
        benchmark_id="^GSPC",
        published_at_utc=pub_utc,
        event_anchor_utc=anchor_utc,
        event_anchor_date=ev_date,
        label_window_start_utc=lw_s,
        label_window_end_utc=lw_e,
        label_available_at_utc=lbl_a,
        horizon_days=5,
        target_name="T5_MARKET_CAR",
        market_car_t5=0.015,
        result_status="COMPLETE",
        corporate_action_in_window=False,
        missing_price_data=False,
        missing_benchmark_data=False,
        prices=future_prices,
        flags=[*base_flags, future_form4_flag],
        rolling_macros=future_macro,
        macro_hypotheses=future_hyp,
        prior_filings=[*base_prior_filings, future_filing, future_form4_filing],
    )

    assert set(clean.features.keys()) == set(with_future.features.keys())
    for k, v_clean in clean.features.items():
        v_fut = with_future.features[k]
        assert (isnan(v_clean) and isnan(v_fut)) or v_clean == v_fut
    assert clean.feature_as_of_utc == with_future.feature_as_of_utc


def test_leakage_guard_rejects_explicitly_contaminated_fixtures_1_2_3_4_6() -> None:
    samples = _clean_sample_series(45)
    base = samples[0]
    future_ts = base.prediction_as_of_utc + timedelta(days=2)

    contaminated_cases = [
        base.model_copy(
            update={
                "feature_as_of_utc": future_ts,
                "feature_sources": [
                    FeatureSourceRecord(
                        table_name="filings",
                        record_id="future_filing",
                        available_at_utc=future_ts,
                        source_published_at_utc=future_ts,
                    )
                ],
            }
        ),
        base.model_copy(
            update={
                "feature_sources": [
                    FeatureSourceRecord(
                        table_name="forensic_flags",
                        record_id="future_form4",
                        available_at_utc=future_ts,
                        source_published_at_utc=future_ts,
                    )
                ],
            }
        ),
        base.model_copy(
            update={
                "feature_sources": [
                    FeatureSourceRecord(
                        table_name="macro_factor_observations",
                        record_id="future_macro_obs",
                        available_at_utc=future_ts,
                        source_published_at_utc=future_ts,
                    )
                ],
            }
        ),
        base.model_copy(
            update={
                "feature_sources": [
                    FeatureSourceRecord(
                        table_name="filings",
                        record_id="amended_10k_future",
                        available_at_utc=future_ts,
                        source_published_at_utc=future_ts,
                        is_amendment=True,
                    )
                ],
            }
        ),
        base.model_copy(
            update={
                "feature_sources": [
                    FeatureSourceRecord(
                        table_name="eod_prices",
                        record_id="future_benchmark_bar",
                        available_at_utc=future_ts,
                        source_published_at_utc=future_ts,
                    )
                ],
            }
        ),
    ]

    for bad_sample in contaminated_cases:
        with pytest.raises(LeakageViolationError):
            filter_contaminated_samples([bad_sample], strict=True)
        kept, violations = filter_contaminated_samples([samples[1], bad_sample], strict=False)
        assert len(kept) == 1
        assert len(violations) >= 1


def test_trap_5_7_8_overlapping_labels_future_scaler_and_future_hparam_detected() -> None:
    samples = _clean_sample_series(55)
    splitter = ExpandingPurgedSplitter()
    splits = splitter.split(samples, SplitConfig(n_splits=3, min_train_events=25, embargo_sessions=5))
    fs0 = splits[0]

    overlapping_train = list(fs0.train_samples)
    bad_train_row = overlapping_train[-1].model_copy(
        update={
            "label_window_end_utc": fs0.test_start_utc + timedelta(days=2),
            "label_available_at_utc": fs0.test_start_utc + timedelta(days=2),
        }
    )
    overlapping_train[-1] = bad_train_row

    prep = TrainOnlyPreprocessor(("trailing_ret_20d",))
    clean_prov = prep.fit(fs0.train_samples, fold_index=0).provenance

    pred_pairs = [
        (ts.event_id, ts.prediction_as_of_utc, ts.feature_as_of_utc, 0.0) for ts in fs0.test_samples
    ]
    audit_overlap = audit_walk_forward_folds(
        folds_data=[(0, overlapping_train, fs0.test_samples, fs0.purge_cutoff_utc, fs0.embargo_end_utc)],
        predictions_by_fold={0: pred_pairs},
        provenance_by_fold={0: clean_prov},
        all_samples=samples,
        embargo_sessions=5,
    )
    assert audit_overlap.passed is False
    assert any(v.code == "OVERLAPPING_TRAINING_LABEL" for v in audit_overlap.violations)

    leaked_scaler_prov = PreprocessorFitProvenance(
        fold_index=0,
        fit_event_ids=tuple(s.event_id for s in (*fs0.train_samples, fs0.test_samples[0])),
        max_fit_anchor_utc=fs0.test_samples[0].prediction_as_of_utc,
        max_fit_label_available_utc=fs0.train_samples[-1].label_available_at_utc,
    )
    audit_scaler = audit_walk_forward_folds(
        folds_data=[(0, fs0.train_samples, fs0.test_samples, fs0.purge_cutoff_utc, fs0.embargo_end_utc)],
        predictions_by_fold={0: pred_pairs},
        provenance_by_fold={0: leaked_scaler_prov},
        all_samples=samples,
        embargo_sessions=5,
    )
    assert audit_scaler.passed is False
    assert any(v.code in ("FUTURE_PREPROCESSOR_FIT", "FUTURE_SCALER_ANCHOR") for v in audit_scaler.violations)

    leaked_hparam_prov = PreprocessorFitProvenance(
        fold_index=0,
        fit_event_ids=tuple(s.event_id for s in fs0.train_samples),
        max_fit_anchor_utc=fs0.train_end_utc,
        max_fit_label_available_utc=fs0.train_samples[-1].label_available_at_utc,
        inner_cv_max_label_utc=fs0.test_end_utc,
        selected_alpha=2.0,
    )
    audit_hparam = audit_walk_forward_folds(
        folds_data=[(0, fs0.train_samples, fs0.test_samples, fs0.purge_cutoff_utc, fs0.embargo_end_utc)],
        predictions_by_fold={0: pred_pairs},
        provenance_by_fold={0: leaked_hparam_prov},
        all_samples=samples,
        embargo_sessions=5,
    )
    assert audit_hparam.passed is False
    assert any(v.code == "FUTURE_HPARAM_SELECTION" for v in audit_hparam.violations)


def test_mutating_future_only_records_preserves_fold_0_predictions_identically() -> None:
    samples = _clean_sample_series(55)
    engine = Step3PurgedWalkForwardEngine()
    cfg = Step3ExperimentConfig(
        experiment_code="MODEL_5",
        model_type="RIDGE",
        n_splits=3,
        min_train_events=25,
        embargo_sessions=5,
    )
    res_clean = engine.run_experiment(samples, cfg)
    fold_0_test_ids = {p.event_id for p in res_clean.predictions if p.fold_index == 0}
    fold_1_start = res_clean.folds[1].test_start_utc

    mutated = []
    for s in samples:
        if s.prediction_as_of_utc >= fold_1_start:
            mutated.append(
                s.model_copy(
                    update={
                        "market_car_t5": 5.0,
                        "features": {**s.features, "trailing_ret_20d": 50.0, "prior_flag_count": 99.0},
                    }
                )
            )
        else:
            mutated.append(s)

    res_mut = engine.run_experiment(mutated, cfg)
    preds_clean_f0 = {p.event_id: p.y_pred for p in res_clean.predictions if p.event_id in fold_0_test_ids}
    preds_mut_f0 = {p.event_id: p.y_pred for p in res_mut.predictions if p.event_id in fold_0_test_ids}
    assert preds_clean_f0 == preds_mut_f0
