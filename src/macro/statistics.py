import math
from collections.abc import Sequence
from typing import Literal

import numpy as np
import statsmodels.api as sm
from pydantic import BaseModel, ConfigDict
from scipy.stats import t as student_t
from statsmodels.stats.diagnostic import acorr_ljungbox, het_breuschpagan
from statsmodels.stats.multitest import multipletests

HypothesisStatus = Literal["CONFIRMED", "REFUTED", "INSUFFICIENT_DATA", "UNSTABLE", "PENDING"]


class ValidationPolicy(BaseModel):
    model_config = ConfigDict(frozen=True)

    min_observations: int = 60
    refute_min_observations: int = 60
    alpha: float = 0.05
    fdr_alpha: float = 0.10
    hac_maxlags: int = 4
    outlier_sigma: float = 5.0
    max_subsample_beta_ratio: float = 5.0


class StatisticalValidationResult(BaseModel):
    model_config = ConfigDict(frozen=True)

    sample_size: int
    rolling_corr: float | None = None
    rolling_beta: float | None = None
    beta_std_error: float | None = None
    t_statistic: float | None = None
    p_value: float | None = None
    r_squared: float | None = None
    newey_west_se: float | None = None
    newey_west_t: float | None = None
    newey_west_p: float | None = None
    autocorr_ljungbox_p: float | None = None
    heteroskedasticity_bp_p: float | None = None
    outlier_trimmed_beta: float | None = None
    outlier_sign_consistent: bool | None = None
    structural_break_ok: bool | None = None
    first_half_beta: float | None = None
    second_half_beta: float | None = None
    zero_variance: bool = False
    fdr_q_value: float | None = None
    hypothesis_status: HypothesisStatus = "PENDING"
    diagnostic_reason: str = ""


def _safe_float(val: float) -> float | None:
    if not math.isfinite(val):
        return None
    return float(val)


def evaluate_exposure_statistics(
    stock_returns: Sequence[float],
    factor_returns: Sequence[float],
    *,
    expected_sign: int = 0,
    policy: ValidationPolicy | None = None,
) -> StatisticalValidationResult:
    cfg = policy or ValidationPolicy()
    if len(stock_returns) != len(factor_returns):
        raise ValueError("stock_returns and factor_returns must have identical length.")

    n = len(stock_returns)
    if n < cfg.min_observations or n < 5:
        return StatisticalValidationResult(
            sample_size=n,
            hypothesis_status="INSUFFICIENT_DATA",
            diagnostic_reason=f"sample_size={n} < min_observations={cfg.min_observations}",
        )

    y = np.asarray(stock_returns, dtype=np.float64)
    x = np.asarray(factor_returns, dtype=np.float64)
    mask = np.isfinite(y) & np.isfinite(x)
    y = y[mask]
    x = x[mask]
    n_eff = int(y.shape[0])
    if n_eff < cfg.min_observations or n_eff < 5:
        return StatisticalValidationResult(
            sample_size=n_eff,
            hypothesis_status="INSUFFICIENT_DATA",
            diagnostic_reason=f"finite sample_size={n_eff} < min_observations={cfg.min_observations}",
        )

    x_std = float(np.std(x, ddof=1))
    y_std = float(np.std(y, ddof=1))
    if x_std <= 1e-12 or y_std <= 1e-12:
        return StatisticalValidationResult(
            sample_size=n_eff,
            zero_variance=True,
            hypothesis_status="INSUFFICIENT_DATA",
            diagnostic_reason="zero variance in stock or factor return series",
        )

    corr_raw = float(np.corrcoef(x, y)[0, 1])
    design = sm.add_constant(x, has_constant="add")
    ols_fit = sm.OLS(y, design).fit()

    beta = float(ols_fit.params[1])
    ols_se = float(ols_fit.bse[1])
    ols_t = float(ols_fit.tvalues[1]) if ols_se > 1e-15 else 0.0
    ols_p = (
        float(ols_fit.pvalues[1])
        if ols_se > 1e-15
        else (float(2.0 * student_t.sf(abs(ols_t), df=n_eff - 2)) if n_eff > 2 else 1.0)
    )
    r_sq = float(ols_fit.rsquared)

    maxlags = min(cfg.hac_maxlags, max(1, (n_eff // 5) - 1))
    hac_fit = ols_fit.get_robustcov_results(cov_type="HAC", maxlags=maxlags)
    nw_se = float(hac_fit.bse[1])
    nw_t = float(hac_fit.tvalues[1]) if nw_se > 1e-15 else 0.0
    nw_p = float(hac_fit.pvalues[1]) if nw_se > 1e-15 else 1.0

    lb_lag = min(5, max(1, n_eff // 10))
    lb_df = acorr_ljungbox(ols_fit.resid, lags=[lb_lag], return_df=True)
    lb_p = float(lb_df["lb_pvalue"].iloc[-1])

    bp_p: float | None = None
    try:
        _, bp_pval, _, _ = het_breuschpagan(ols_fit.resid, design)
        bp_p = _safe_float(float(bp_pval))
    except Exception:
        bp_p = None

    med_y = float(np.median(y))
    mad_y = float(np.median(np.abs(y - med_y))) * 1.4826
    med_x = float(np.median(x))
    mad_x = float(np.median(np.abs(x - med_x))) * 1.4826
    outlier_beta: float | None = beta
    outlier_sign_ok = True
    if mad_y > 1e-12 and mad_x > 1e-12:
        y_lo, y_hi = med_y - cfg.outlier_sigma * mad_y, med_y + cfg.outlier_sigma * mad_y
        x_lo, x_hi = med_x - cfg.outlier_sigma * mad_x, med_x + cfg.outlier_sigma * mad_x
        y_trim = np.clip(y, y_lo, y_hi)
        x_trim = np.clip(x, x_lo, x_hi)
        if float(np.std(x_trim, ddof=1)) > 1e-12:
            trim_fit = sm.OLS(y_trim, sm.add_constant(x_trim, has_constant="add")).fit()
            trimmed_val = float(trim_fit.params[1])
            outlier_beta = trimmed_val
            outlier_sign_ok = (beta == 0.0) or (trimmed_val == 0.0) or ((beta > 0) == (trimmed_val > 0))

    mid = n_eff // 2
    first_beta: float | None = None
    second_beta: float | None = None
    structural_ok = True
    if mid >= 10 and (n_eff - mid) >= 10:
        x1, y1 = x[:mid], y[:mid]
        x2, y2 = x[mid:], y[mid:]
        if float(np.std(x1, ddof=1)) > 1e-12 and float(np.std(x2, ddof=1)) > 1e-12:
            f1 = sm.OLS(y1, sm.add_constant(x1, has_constant="add")).fit()
            f2 = sm.OLS(y2, sm.add_constant(x2, has_constant="add")).fit()
            first_beta = float(f1.params[1])
            second_beta = float(f2.params[1])
            p1 = float(f1.pvalues[1])
            p2 = float(f2.pvalues[1])
            opposite_sig = (first_beta * second_beta < 0) and (p1 <= 0.15 and p2 <= 0.15)
            ratio_bad = (
                abs(first_beta) > 1e-9
                and abs(second_beta) > 1e-9
                and max(abs(first_beta / second_beta), abs(second_beta / first_beta)) > cfg.max_subsample_beta_ratio
                and (p1 <= 0.10 or p2 <= 0.10)
            )
            if opposite_sig or ratio_bad:
                structural_ok = False

    status, reason = classify_hypothesis_status(
        expected_sign=expected_sign,
        beta=beta,
        p_value=ols_p,
        newey_west_p=nw_p,
        fdr_q_value=nw_p,
        sample_size=n_eff,
        structural_break_ok=structural_ok,
        outlier_sign_consistent=outlier_sign_ok,
        zero_variance=False,
        policy=cfg,
    )

    return StatisticalValidationResult(
        sample_size=n_eff,
        rolling_corr=_safe_float(corr_raw),
        rolling_beta=_safe_float(beta),
        beta_std_error=_safe_float(ols_se),
        t_statistic=_safe_float(ols_t),
        p_value=_safe_float(ols_p),
        r_squared=_safe_float(r_sq),
        newey_west_se=_safe_float(nw_se),
        newey_west_t=_safe_float(nw_t),
        newey_west_p=_safe_float(nw_p),
        autocorr_ljungbox_p=_safe_float(lb_p),
        heteroskedasticity_bp_p=bp_p,
        outlier_trimmed_beta=_safe_float(outlier_beta) if outlier_beta is not None else None,
        outlier_sign_consistent=outlier_sign_ok,
        structural_break_ok=structural_ok,
        first_half_beta=_safe_float(first_beta) if first_beta is not None else None,
        second_half_beta=_safe_float(second_beta) if second_beta is not None else None,
        zero_variance=False,
        fdr_q_value=_safe_float(nw_p),
        hypothesis_status=status,
        diagnostic_reason=reason,
    )


def classify_hypothesis_status(
    *,
    expected_sign: int,
    beta: float | None,
    p_value: float | None,
    newey_west_p: float | None,
    fdr_q_value: float | None,
    sample_size: int,
    structural_break_ok: bool,
    outlier_sign_consistent: bool,
    zero_variance: bool,
    policy: ValidationPolicy | None = None,
) -> tuple[HypothesisStatus, str]:
    cfg = policy or ValidationPolicy()
    if zero_variance or beta is None or sample_size < cfg.min_observations:
        return "INSUFFICIENT_DATA", "Insufficient observations or zero factor/return variance."
    if not structural_break_ok:
        return "UNSTABLE", "Subsample beta instability or regime sign reversal detected."
    if not outlier_sign_consistent:
        return "UNSTABLE", "Raw OLS beta sign disagrees with outlier-winsorized beta."

    eff_p = newey_west_p if newey_west_p is not None else (p_value if p_value is not None else 1.0)
    eff_q = fdr_q_value if fdr_q_value is not None else eff_p
    emp_sign = 1 if beta > 0 else (-1 if beta < 0 else 0)

    if expected_sign != 0:
        if emp_sign == expected_sign and eff_p <= cfg.alpha and eff_q <= cfg.fdr_alpha:
            return "CONFIRMED", "HAC p-value, BH-FDR q-value, sign alignment, and regime stability all pass."
        if (
            sample_size >= cfg.refute_min_observations
            and emp_sign == -expected_sign
            and eff_p <= cfg.alpha
            and eff_q <= cfg.fdr_alpha
        ):
            return "REFUTED", "Statistically significant stable relationship in the opposite sign of hypothesis."
        return "PENDING", "Statistical evidence insufficient to confirm or contradict directional hypothesis."

    if eff_p <= cfg.alpha and eff_q <= cfg.fdr_alpha:
        return "CONFIRMED", "Statistically significant stable non-directional factor relationship."
    return "PENDING", "Non-significant empirical relationship without structural contradiction."


def apply_benjamini_hochberg_fdr(
    results: Sequence[StatisticalValidationResult],
    *,
    expected_signs: Sequence[int],
    policy: ValidationPolicy | None = None,
) -> list[StatisticalValidationResult]:
    cfg = policy or ValidationPolicy()
    if len(results) != len(expected_signs):
        raise ValueError("results and expected_signs must have identical length.")
    if not results:
        return []

    indexed_p: list[tuple[int, float]] = []
    for idx, res in enumerate(results):
        p_val = res.newey_west_p if res.newey_west_p is not None else res.p_value
        if p_val is not None and res.hypothesis_status != "INSUFFICIENT_DATA":
            indexed_p.append((idx, max(0.0, min(1.0, p_val))))

    q_by_idx: dict[int, float] = {}
    if indexed_p:
        _, qvals, _, _ = multipletests([p for _, p in indexed_p], alpha=cfg.fdr_alpha, method="fdr_bh")
        for (orig_idx, _), qv in zip(indexed_p, qvals, strict=True):
            q_by_idx[orig_idx] = float(qv)

    adjusted: list[StatisticalValidationResult] = []
    for idx, res in enumerate(results):
        qv = q_by_idx.get(idx)
        new_status, new_reason = classify_hypothesis_status(
            expected_sign=expected_signs[idx],
            beta=res.rolling_beta,
            p_value=res.p_value,
            newey_west_p=res.newey_west_p,
            fdr_q_value=qv,
            sample_size=res.sample_size,
            structural_break_ok=bool(res.structural_break_ok if res.structural_break_ok is not None else True),
            outlier_sign_consistent=bool(
                res.outlier_sign_consistent if res.outlier_sign_consistent is not None else True
            ),
            zero_variance=res.zero_variance,
            policy=cfg,
        )
        adjusted.append(
            res.model_copy(
                update={
                    "fdr_q_value": qv,
                    "hypothesis_status": new_status,
                    "diagnostic_reason": new_reason,
                }
            )
        )
    return adjusted
