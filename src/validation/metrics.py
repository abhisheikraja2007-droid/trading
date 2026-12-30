from collections import defaultdict
from collections.abc import Sequence
from math import isfinite
from uuid import UUID

import numpy as np
from numpy.typing import NDArray
from scipy import stats

from validation.features import Step3EventSample


def _safe_float(val: float | None) -> float | None:
    if val is None or not isfinite(val):
        return None
    return float(val)


def compute_clustered_mean_se(
    values: Sequence[float],
    cluster_ids: Sequence[UUID],
) -> float | None:
    n = len(values)
    if n < 2:
        return None
    arr = np.asarray(values, dtype=np.float64)
    mu = float(np.mean(arr))
    cluster_sums: dict[UUID, float] = defaultdict(float)
    for v, cid in zip(values, cluster_ids, strict=True):
        cluster_sums[cid] += float(v) - mu
    g = len(cluster_sums)
    if g < 2:
        return _safe_float(float(np.std(arr, ddof=1) / np.sqrt(n)))
    sum_sq = sum(s * s for s in cluster_sums.values())
    correction = (g / float(g - 1)) * (1.0 / float(n * n))
    return _safe_float(float(np.sqrt(max(0.0, correction * sum_sq))))


def compute_flagged_spread_stats(
    test_samples: Sequence[Step3EventSample],
    y_true: NDArray[np.float64],
    y_pred: NDArray[np.float64],
) -> tuple[float | None, float | None, float | None, str]:
    flagged_vals = [
        float(yt)
        for s, yt in zip(test_samples, y_true, strict=True)
        if s.features.get("has_active_forensic_flag", 0.0) >= 0.5
    ]
    unflagged_vals = [
        float(yt)
        for s, yt in zip(test_samples, y_true, strict=True)
        if s.features.get("has_active_forensic_flag", 0.0) < 0.5
    ]
    flagged_clusters = [
        s.entity_id for s in test_samples if s.features.get("has_active_forensic_flag", 0.0) >= 0.5
    ]
    unflagged_clusters = [
        s.entity_id for s in test_samples if s.features.get("has_active_forensic_flag", 0.0) < 0.5
    ]
    basis = "FORENSIC_FLAGGED_VS_UNFLAGGED"

    if len(flagged_vals) < 3 or len(unflagged_vals) < 3:
        if float(np.std(y_pred)) > 1e-12 and y_true.size >= 6:
            med = float(np.median(y_pred))
            flagged_vals = [float(yt) for yt, yp in zip(y_true, y_pred, strict=True) if yp < med]
            unflagged_vals = [float(yt) for yt, yp in zip(y_true, y_pred, strict=True) if yp >= med]
            flagged_clusters = [s.entity_id for s, yp in zip(test_samples, y_pred, strict=True) if yp < med]
            unflagged_clusters = [s.entity_id for s, yp in zip(test_samples, y_pred, strict=True) if yp >= med]
            basis = "PREDICTION_BELOW_VS_ABOVE_MEDIAN"
        else:
            return None, None, None, basis

    if len(flagged_vals) < 2 or len(unflagged_vals) < 2:
        return None, None, None, basis

    f_arr = np.asarray(flagged_vals, dtype=np.float64)
    u_arr = np.asarray(unflagged_vals, dtype=np.float64)
    spread = float(np.mean(f_arr) - np.mean(u_arr))

    welch_t: float | None = None
    if float(np.std(f_arr, ddof=1)) > 1e-12 or float(np.std(u_arr, ddof=1)) > 1e-12:
        t_res = stats.ttest_ind(f_arr, u_arr, equal_var=False)
        welch_t = _safe_float(float(t_res.statistic))

    se_f = compute_clustered_mean_se(flagged_vals, flagged_clusters)
    se_u = compute_clustered_mean_se(unflagged_vals, unflagged_clusters)
    clustered_t: float | None = None
    if se_f is not None and se_u is not None:
        denom = float(np.sqrt(se_f * se_f + se_u * se_u))
        if denom > 1e-12:
            clustered_t = _safe_float(spread / denom)

    return _safe_float(spread), welch_t, clustered_t, basis


def compute_step3_metrics(
    *,
    test_samples: Sequence[Step3EventSample],
    y_true: NDArray[np.float64],
    y_pred: NDArray[np.float64],
    y_prob: NDArray[np.float64] | None = None,
    is_binary: bool = False,
) -> dict[str, float | int | str | None]:
    n = int(y_true.size)
    if n == 0:
        return {
            "sample_count": 0,
            "positive_count": 0,
            "negative_count": 0,
            "spearman_rank_ic": None,
            "directional_hit_rate": None,
            "mean_t5_car": None,
            "mean_t5_car_clustered_se": None,
            "flagged_vs_unflagged_car_spread": None,
            "spread_t_statistic": None,
            "spread_clustered_t_statistic": None,
            "spread_basis": "NONE",
            "r2_oos": None,
            "mae": None,
            "rmse": None,
            "auroc": None,
        }

    pos_count = int(np.sum(y_true > 0.0))
    neg_count = int(np.sum(y_true <= 0.0))
    mean_car = float(np.mean(y_true))
    clustered_se = compute_clustered_mean_se(
        [float(v) for v in y_true],
        [s.entity_id for s in test_samples],
    )

    err = y_true - y_pred
    rmse = float(np.sqrt(np.mean(err**2)))
    mae = float(np.mean(np.abs(err)))
    ss_res = float(np.sum(err**2))
    ss_tot = float(np.sum((y_true - mean_car) ** 2))
    r2_oos = _safe_float(1.0 - ss_res / ss_tot) if ss_tot > 1e-15 else None

    if is_binary:
        pred_pos = (y_prob if y_prob is not None else y_pred) >= 0.5
        true_pos = y_true > 0.5
        hit_rate = _safe_float(float(np.mean(pred_pos == true_pos)))
        score_vec = y_prob if y_prob is not None else y_pred
    else:
        non_zero_pred = y_pred != 0.0
        if np.any(non_zero_pred):
            pred_sign = y_pred[non_zero_pred] > 0.0
            true_sign = y_true[non_zero_pred] > 0.0
            hit_rate = _safe_float(float(np.mean(pred_sign == true_sign)))
        else:
            hit_rate = _safe_float(float(np.mean(y_true == 0.0)))
        score_vec = y_pred

    spearman_ic: float | None = None
    if n >= 3 and float(np.std(y_true)) > 1e-12 and float(np.std(score_vec)) > 1e-12:
        sr = float(stats.spearmanr(y_true, score_vec).statistic)
        spearman_ic = _safe_float(sr)

    car_for_spread = np.array(
        [
            float(s.market_car_t5) if s.market_car_t5 is not None else float(yt)
            for s, yt in zip(test_samples, y_true, strict=True)
        ],
        dtype=np.float64,
    )
    spread, spread_t, spread_cl_t, spread_basis = compute_flagged_spread_stats(
        test_samples,
        car_for_spread,
        score_vec,
    )

    auroc: float | None = None
    if is_binary and pos_count > 0 and neg_count > 0:
        pos_mask = y_true > 0.5
        ranks = np.asarray(stats.rankdata(score_vec), dtype=np.float64)
        rank_sum_pos = float(np.sum(ranks[pos_mask]))
        auroc = _safe_float((rank_sum_pos - (pos_count * (pos_count + 1)) / 2.0) / float(pos_count * neg_count))

    return {
        "sample_count": n,
        "positive_count": pos_count,
        "negative_count": neg_count,
        "spearman_rank_ic": spearman_ic,
        "directional_hit_rate": hit_rate,
        "mean_t5_car": _safe_float(mean_car),
        "mean_t5_car_clustered_se": clustered_se,
        "flagged_vs_unflagged_car_spread": spread,
        "spread_t_statistic": spread_t,
        "spread_clustered_t_statistic": spread_cl_t,
        "spread_basis": spread_basis,
        "r2_oos": r2_oos,
        "mae": _safe_float(mae),
        "rmse": _safe_float(rmse),
        "auroc": auroc,
    }


def compare_against_baselines(
    *,
    experiment_results: dict[str, dict[str, float | int | str | None]],
    fold_metrics_by_exp: dict[str, list[dict[str, float | int | str | None]]],
) -> dict[str, dict[str, float | int | str | None]]:
    comparisons: dict[str, dict[str, float | int | str | None]] = {}
    zero_m = experiment_results.get("MODEL_0", {})
    mean_m = experiment_results.get("MODEL_1", {})
    mkt_m = experiment_results.get("MODEL_2", {})

    def _f(d: dict[str, float | int | str | None], k: str) -> float | None:
        v = d.get(k)
        return float(v) if isinstance(v, (int, float)) else None

    for code, m in experiment_results.items():
        rmse = _f(m, "rmse")
        mae = _f(m, "mae")
        r2 = _f(m, "r2_oos")
        ic = _f(m, "spearman_rank_ic")

        z_rmse, mean_rmse, mkt_rmse = _f(zero_m, "rmse"), _f(mean_m, "rmse"), _f(mkt_m, "rmse")
        mkt_ic = _f(mkt_m, "spearman_rank_ic")

        fold_list = fold_metrics_by_exp.get(code, [])
        mkt_folds = fold_metrics_by_exp.get("MODEL_2", [])
        beat_mkt_rmse_folds = 0
        compared_folds = 0
        for fm, mf in zip(fold_list, mkt_folds, strict=False):
            fr, mr = _f(fm, "rmse"), _f(mf, "rmse")
            if fr is not None and mr is not None:
                compared_folds += 1
                if fr < mr:
                    beat_mkt_rmse_folds += 1

        fold_ics = [v for fm in fold_list if (v := _f(fm, "spearman_rank_ic")) is not None]
        ic_fold_mean = float(np.mean(fold_ics)) if fold_ics else None
        ic_fold_std = float(np.std(fold_ics, ddof=1)) if len(fold_ics) >= 2 else None

        comparisons[code] = {
            "delta_rmse_vs_zero": (rmse - z_rmse) if rmse is not None and z_rmse is not None else None,
            "delta_rmse_vs_hist_mean": (rmse - mean_rmse) if rmse is not None and mean_rmse is not None else None,
            "delta_rmse_vs_market_only": (rmse - mkt_rmse) if rmse is not None and mkt_rmse is not None else None,
            "delta_spearman_ic_vs_market_only": (ic - mkt_ic) if ic is not None and mkt_ic is not None else None,
            "rmse": rmse,
            "mae": mae,
            "r2_oos": r2,
            "spearman_rank_ic": ic,
            "fold_ic_mean": _safe_float(ic_fold_mean),
            "fold_ic_std": _safe_float(ic_fold_std),
            "folds_beating_market_only_rmse": beat_mkt_rmse_folds,
            "folds_compared": compared_folds,
        }
    return comparisons
