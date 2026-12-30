from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from math import isclose

import numpy as np

from macro.rolling_exposure import align_and_compute_windows, transform_factor_series
from macro.statistics import (
    StatisticalValidationResult,
    ValidationPolicy,
    apply_benjamini_hochberg_fdr,
    classify_hypothesis_status,
    evaluate_exposure_statistics,
)


def _business_dates(n: int, start: date = date(2024, 1, 2)) -> list[date]:
    out: list[date] = []
    cur = start
    while len(out) < n:
        if cur.weekday() < 5:
            out.append(cur)
        cur = cur + timedelta(days=1)
    return out


def test_rolling_correlation_beta_and_pvalue_match_exact_formulas() -> None:
    rng = np.random.default_rng(42)
    x = rng.normal(0.0, 0.015, size=260)
    noise = rng.normal(0.0, 0.004, size=260)
    y = 0.0002 + 1.45 * x + noise

    res = evaluate_exposure_statistics(
        y.tolist(),
        x.tolist(),
        expected_sign=1,
        policy=ValidationPolicy(min_observations=60, refute_min_observations=60),
    )
    expected_corr = float(np.corrcoef(x, y)[0, 1])
    expected_beta = float(np.cov(x, y, ddof=1)[0, 1] / np.var(x, ddof=1))

    assert res.sample_size == 260
    assert res.rolling_corr is not None and isclose(res.rolling_corr, expected_corr, rel_tol=1e-9, abs_tol=1e-12)
    assert res.rolling_beta is not None and isclose(res.rolling_beta, expected_beta, rel_tol=1e-9, abs_tol=1e-12)
    assert res.p_value is not None and res.p_value < 1e-6
    assert res.newey_west_p is not None and res.newey_west_p < 1e-6
    assert res.hypothesis_status == "CONFIRMED"


def test_insignificant_pvalue_returns_pending_not_refuted() -> None:
    status, _ = classify_hypothesis_status(
        expected_sign=1,
        beta=-0.05,
        p_value=0.48,
        newey_west_p=0.52,
        fdr_q_value=0.60,
        sample_size=252,
        structural_break_ok=True,
        outlier_sign_consistent=True,
        zero_variance=False,
    )
    assert status == "PENDING"

    refuted, _ = classify_hypothesis_status(
        expected_sign=1,
        beta=-0.85,
        p_value=0.0001,
        newey_west_p=0.0005,
        fdr_q_value=0.001,
        sample_size=252,
        structural_break_ok=True,
        outlier_sign_consistent=True,
        zero_variance=False,
    )
    assert refuted == "REFUTED"


def test_structural_break_marks_hypothesis_unstable() -> None:
    rng = np.random.default_rng(7)
    x = rng.normal(0.0, 0.02, size=120)
    y = np.concatenate([2.0 * x[:60], -2.0 * x[60:]]) + rng.normal(0.0, 0.003, size=120)

    res = evaluate_exposure_statistics(
        y.tolist(),
        x.tolist(),
        expected_sign=1,
        policy=ValidationPolicy(min_observations=60),
    )
    assert res.structural_break_ok is False
    assert res.hypothesis_status == "UNSTABLE"


def test_zero_variance_and_insufficient_counts_return_insufficient_data() -> None:
    const_x = [0.01] * 80
    y = [float(i) * 0.001 for i in range(80)]
    zv_res = evaluate_exposure_statistics(y, const_x, expected_sign=1)
    assert zv_res.zero_variance is True
    assert zv_res.hypothesis_status == "INSUFFICIENT_DATA"

    short_res = evaluate_exposure_statistics([0.01, -0.02, 0.03], [0.005, -0.01, 0.02], expected_sign=1)
    assert short_res.sample_size == 3
    assert short_res.hypothesis_status == "INSUFFICIENT_DATA"


def test_benjamini_hochberg_fdr_adjusts_multiple_testing() -> None:
    r1 = StatisticalValidationResult(
        sample_size=120,
        rolling_corr=0.65,
        rolling_beta=1.2,
        p_value=0.001,
        newey_west_p=0.001,
        structural_break_ok=True,
        outlier_sign_consistent=True,
        hypothesis_status="CONFIRMED",
    )
    r2 = StatisticalValidationResult(
        sample_size=120,
        rolling_corr=0.18,
        rolling_beta=0.25,
        p_value=0.04,
        newey_west_p=0.04,
        structural_break_ok=True,
        outlier_sign_consistent=True,
        hypothesis_status="CONFIRMED",
    )
    r3 = StatisticalValidationResult(
        sample_size=120,
        rolling_corr=0.03,
        rolling_beta=0.04,
        p_value=0.50,
        newey_west_p=0.50,
        structural_break_ok=True,
        outlier_sign_consistent=True,
        hypothesis_status="PENDING",
    )
    adj = apply_benjamini_hochberg_fdr(
        [r1, r2, r3],
        expected_signs=[1, 1, 1],
        policy=ValidationPolicy(alpha=0.05, fdr_alpha=0.05, min_observations=60),
    )
    assert adj[0].fdr_q_value is not None and adj[0].fdr_q_value < 0.05
    assert adj[0].hypothesis_status == "CONFIRMED"
    assert adj[1].fdr_q_value is not None and adj[1].fdr_q_value > 0.05
    assert adj[1].hypothesis_status == "PENDING"
    assert adj[2].hypothesis_status == "PENDING"


def test_missing_market_sessions_are_aligned_by_date_not_imputed_as_zero() -> None:
    dates = _business_dates(270)
    rng = np.random.default_rng(123)
    eq_ret: list[tuple[date, float, datetime]] = []
    fac_obs: list[tuple[date, Decimal | None, datetime]] = []
    level = Decimal("100.0")

    for i, d in enumerate(dates):
        ts = datetime(d.year, d.month, d.day, 21, 0, tzinfo=UTC)
        step = float(rng.normal(0.0, 0.01))
        level = level * Decimal(f"{1.0 + step:.8f}")
        if i % 9 != 0:
            fac_obs.append((d, level, ts))
        if i % 7 != 0:
            eq_ret.append((d, 0.8 * step + float(rng.normal(0.0, 0.002)), ts))

    transformed = transform_factor_series(fac_obs, "SIMPLE_RETURN")
    cutoff = datetime(2026, 12, 31, 23, 59, tzinfo=UTC)
    primary, res_60, res_252, hash_a, _ = align_and_compute_windows(
        eq_ret,
        transformed,
        as_of_utc=cutoff,
        expected_sign=1,
        policy=ValidationPolicy(min_observations=60),
    )
    _, _, _, hash_b, _ = align_and_compute_windows(
        eq_ret,
        transformed,
        as_of_utc=cutoff,
        expected_sign=1,
        policy=ValidationPolicy(min_observations=60),
    )
    assert hash_a == hash_b
    assert res_60.sample_size == 60
    assert res_252.sample_size < 252
    assert res_252.hypothesis_status == "INSUFFICIENT_DATA"
    assert primary.sample_size == 60
