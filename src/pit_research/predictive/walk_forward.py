import warnings
from bisect import bisect_right
from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime, timedelta
from functools import lru_cache
from math import isfinite
from uuid import UUID, uuid4

import exchange_calendars as xcals
import numpy as np
import statsmodels.api as sm
from numpy.typing import NDArray
from scipy import optimize, special, stats
from sqlalchemy.orm import Session

from pit_research.db.temporal import ensure_utc
from pit_research.phase2.contracts import (
    FoldResult,
    LeakageAuditReport,
    PredictionRecord,
    ValidationConfig,
    WalkForwardSummary,
)
from pit_research.phase2.repositories import persist_walk_forward_run
from pit_research.predictive.features import EventFeatureRow


@lru_cache(maxsize=4)
def _xnys_session_dates() -> tuple[date, ...]:
    cal = xcals.get_calendar("XNYS")
    return tuple(ts.date() for ts in cal.sessions)


def _step_weekdays(anchor: date, delta_sessions: int) -> date:
    if delta_sessions == 0:
        return anchor
    step = 1 if delta_sessions > 0 else -1
    remaining = abs(delta_sessions)
    curr = anchor
    while remaining > 0:
        curr += timedelta(days=step)
        if curr.weekday() < 5:
            remaining -= 1
    return curr


def subtract_trading_sessions_utc(ref_utc: datetime, n_sessions: int) -> datetime:
    """Shift a UTC timestamp back by n_sessions trading sessions."""
    ref = ensure_utc(ref_utc)
    if n_sessions <= 0:
        return ref
    ref_date = ref.date()
    sessions = _xnys_session_dates()
    if sessions[0] <= ref_date <= sessions[-1]:
        idx = bisect_right(sessions, ref_date) - 1
        on_trading_day = idx >= 0 and sessions[idx] == ref_date
        target_idx = idx - n_sessions if on_trading_day else idx - (n_sessions - 1)
        if target_idx >= 0:
            td = sessions[target_idx]
            return datetime(
                td.year, td.month, td.day, ref.hour, ref.minute, ref.second, ref.microsecond, tzinfo=UTC
            )
    td = _step_weekdays(ref_date, -n_sessions)
    return datetime(td.year, td.month, td.day, ref.hour, ref.minute, ref.second, ref.microsecond, tzinfo=UTC)


def add_trading_sessions_utc(ref_utc: datetime, n_sessions: int) -> datetime:
    """Shift a UTC timestamp forward by n_sessions trading sessions."""
    ref = ensure_utc(ref_utc)
    if n_sessions <= 0:
        return ref
    ref_date = ref.date()
    sessions = _xnys_session_dates()
    if sessions[0] <= ref_date <= sessions[-1]:
        idx = bisect_right(sessions, ref_date) - 1
        target_idx = idx + n_sessions
        if 0 <= target_idx < len(sessions):
            td = sessions[target_idx]
            return datetime(
                td.year, td.month, td.day, ref.hour, ref.minute, ref.second, ref.microsecond, tzinfo=UTC
            )
    td = _step_weekdays(ref_date, n_sessions)
    return datetime(td.year, td.month, td.day, ref.hour, ref.minute, ref.second, ref.microsecond, tzinfo=UTC)


def _extract_feature_matrix(
    rows: Sequence[EventFeatureRow],
    feature_names: tuple[str, ...],
) -> NDArray[np.float64]:
    mat = np.zeros((len(rows), len(feature_names)), dtype=np.float64)
    for i, row in enumerate(rows):
        for j, name in enumerate(feature_names):
            val = float(row.features.get(name, 0.0))
            mat[i, j] = val if isfinite(val) else 0.0
    return mat


def _fit_train_scaler(
    x_train: NDArray[np.float64],
) -> tuple[NDArray[np.float64], NDArray[np.float64]]:
    mean = np.mean(x_train, axis=0)
    std = np.std(x_train, axis=0, ddof=0)
    scale = np.where(std > 1e-12, std, 1.0)
    return mean, scale


def _fit_predict_ols(
    x_train_scaled: NDArray[np.float64],
    y_train: NDArray[np.float64],
    x_test_scaled: NDArray[np.float64],
    feature_names: tuple[str, ...],
    l2_alpha: float = 1e-4,
) -> tuple[NDArray[np.float64], dict[str, float]]:
    n_train, n_features = x_train_scaled.shape
    x_design = np.column_stack([np.ones(n_train, dtype=np.float64), x_train_scaled])
    penalty = np.diag(np.array([0.0] + [l2_alpha] * n_features, dtype=np.float64))
    lhs = x_design.T @ x_design + penalty
    rhs = x_design.T @ y_train
    try:
        theta = np.linalg.solve(lhs, rhs)
    except np.linalg.LinAlgError:
        theta, _, _, _ = np.linalg.lstsq(lhs, rhs, rcond=None)
    intercept = float(theta[0])
    weights = theta[1:]
    y_pred = intercept + x_test_scaled @ weights
    coeffs: dict[str, float] = {"intercept": intercept}
    for name, w in zip(feature_names, weights, strict=True):
        coeffs[name] = float(w)
    return y_pred.astype(np.float64), coeffs


def _fit_l2_logit_scipy(
    x_design: NDArray[np.float64],
    y_train: NDArray[np.float64],
    l2_alpha: float = 1e-2,
) -> NDArray[np.float64]:
    n_train, n_cols = x_design.shape

    def objective(theta: NDArray[np.float64]) -> tuple[float, NDArray[np.float64]]:
        logits = np.clip(x_design @ theta, -30.0, 30.0)
        loss = float(np.mean(np.logaddexp(0.0, logits) - y_train * logits))
        reg = 0.5 * l2_alpha * float(np.sum(theta[1:] ** 2))
        probs = special.expit(logits)
        grad = (x_design.T @ (probs - y_train)) / float(n_train)
        grad[1:] += l2_alpha * theta[1:]
        return loss + reg, grad.astype(np.float64)

    init = np.zeros(n_cols, dtype=np.float64)
    res = optimize.minimize(objective, init, jac=True, method="L-BFGS-B")
    return np.asarray(res.x, dtype=np.float64)


def _fit_predict_logit(
    x_train_scaled: NDArray[np.float64],
    y_train: NDArray[np.float64],
    x_test_scaled: NDArray[np.float64],
    feature_names: tuple[str, ...],
    l2_alpha: float = 1e-2,
) -> tuple[NDArray[np.float64], NDArray[np.float64], dict[str, float]]:
    n_train = x_train_scaled.shape[0]
    unique_classes = np.unique(y_train)
    if unique_classes.size < 2:
        p_const = float(np.clip(np.mean(y_train), 1e-6, 1.0 - 1e-6))
        intercept = float(np.log(p_const / (1.0 - p_const)))
        probs = np.full(x_test_scaled.shape[0], p_const, dtype=np.float64)
        preds = np.where(probs >= 0.5, 1.0, 0.0).astype(np.float64)
        coeffs = {"intercept": intercept, **{name: 0.0 for name in feature_names}}
        return preds, probs, coeffs

    x_design = np.column_stack([np.ones(n_train, dtype=np.float64), x_train_scaled])
    theta: NDArray[np.float64] | None = None
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            model = sm.Logit(y_train, x_design)
            fitted = model.fit(disp=False, maxiter=200)
        converged = bool(fitted.mle_retvals.get("converged", False))
        params = np.asarray(fitted.params, dtype=np.float64)
        if converged and np.all(np.isfinite(params)) and float(np.max(np.abs(params))) <= 25.0:
            theta = params
    except Exception:
        theta = None

    if theta is None:
        theta = _fit_l2_logit_scipy(x_design, y_train, l2_alpha=l2_alpha)

    intercept = float(theta[0])
    weights = theta[1:]
    logits_test = np.clip(intercept + x_test_scaled @ weights, -30.0, 30.0)
    probs = special.expit(logits_test).astype(np.float64)
    preds = np.where(probs >= 0.5, 1.0, 0.0).astype(np.float64)
    coeffs_out: dict[str, float] = {"intercept": intercept}
    for name, w in zip(feature_names, weights, strict=True):
        coeffs_out[name] = float(w)
    return preds, probs, coeffs_out


def _compute_regression_metrics(
    y_true: NDArray[np.float64],
    y_pred: NDArray[np.float64],
) -> dict[str, float | None]:
    n = int(y_true.size)
    if n == 0:
        return {
            "rmse": None,
            "mae": None,
            "r2_oos": None,
            "pearson_ic": None,
            "spearman_ic": None,
            "n_test": 0.0,
        }
    err = y_true - y_pred
    rmse = float(np.sqrt(np.mean(err**2)))
    mae = float(np.mean(np.abs(err)))
    ss_res = float(np.sum(err**2))
    ss_tot = float(np.sum((y_true - np.mean(y_true)) ** 2))
    r2_oos = float(1.0 - ss_res / ss_tot) if ss_tot > 1e-15 else None

    pearson_ic: float | None = None
    spearman_ic: float | None = None
    if n >= 2 and float(np.std(y_true)) > 1e-12 and float(np.std(y_pred)) > 1e-12:
        pr = float(stats.pearsonr(y_true, y_pred).statistic)
        sr = float(stats.spearmanr(y_true, y_pred).statistic)
        pearson_ic = pr if isfinite(pr) else None
        spearman_ic = sr if isfinite(sr) else None

    return {
        "rmse": rmse,
        "mae": mae,
        "r2_oos": r2_oos,
        "pearson_ic": pearson_ic,
        "spearman_ic": spearman_ic,
        "n_test": float(n),
    }


def _compute_classification_metrics(
    y_true: NDArray[np.float64],
    y_pred: NDArray[np.float64],
    y_prob: NDArray[np.float64],
) -> dict[str, float | None]:
    n = int(y_true.size)
    if n == 0:
        return {
            "accuracy": None,
            "balanced_accuracy": None,
            "auroc": None,
            "log_loss": None,
            "brier_score": None,
            "n_test": 0.0,
        }
    accuracy = float(np.mean(y_pred == y_true))
    p_clip = np.clip(y_prob, 1e-15, 1.0 - 1e-15)
    log_loss = float(-np.mean(y_true * np.log(p_clip) + (1.0 - y_true) * np.log(1.0 - p_clip)))
    brier_score = float(np.mean((y_prob - y_true) ** 2))

    pos_mask = y_true == 1.0
    neg_mask = y_true == 0.0
    n_pos = int(np.sum(pos_mask))
    n_neg = int(np.sum(neg_mask))

    balanced_accuracy: float | None = None
    auroc: float | None = None
    if n_pos > 0 and n_neg > 0:
        tpr = float(np.mean(y_pred[pos_mask] == 1.0))
        tnr = float(np.mean(y_pred[neg_mask] == 0.0))
        balanced_accuracy = 0.5 * (tpr + tnr)
        ranks = np.asarray(stats.rankdata(y_prob), dtype=np.float64)
        rank_sum_pos = float(np.sum(ranks[pos_mask]))
        auroc = float((rank_sum_pos - (n_pos * (n_pos + 1)) / 2.0) / float(n_pos * n_neg))

    return {
        "accuracy": accuracy,
        "balanced_accuracy": balanced_accuracy,
        "auroc": auroc,
        "log_loss": log_loss,
        "brier_score": brier_score,
        "n_test": float(n),
    }


def run_leakage_audit(
    config: ValidationConfig,
    folds: Sequence[FoldResult],
    predictions: Sequence[PredictionRecord],
    feature_rows: Sequence[EventFeatureRow],
    fold_train_events: Mapping[int, Sequence[EventFeatureRow]] | None = None,
) -> LeakageAuditReport:
    """Verify purge/embargo bounds, chronology, train/test disjointness, and feature timestamps."""
    failures: list[str] = []
    checks_run = 0

    checks_run += 1
    required_purge = max(30, config.horizon_days)
    if config.purge_sessions < required_purge:
        failures.append(
            f"purge_sessions={config.purge_sessions} violates minimum {required_purge} "
            f"(max(30, horizon_days={config.horizon_days}))."
        )
    if config.embargo_sessions < 30:
        failures.append(f"embargo_sessions={config.embargo_sessions} violates minimum 30.")

    checks_run += 1
    if not folds:
        failures.append("No folds were produced for validation run.")

    prev_test_end: datetime | None = None
    for fold in folds:
        tr_start = ensure_utc(fold.train_start_utc)
        tr_end = ensure_utc(fold.train_end_utc)
        p_end = ensure_utc(fold.purge_end_utc)
        te_start = ensure_utc(fold.test_start_utc)
        te_end = ensure_utc(fold.test_end_utc)
        if not (tr_start < tr_end <= p_end <= te_start < te_end):
            failures.append(
                f"Fold {fold.fold_index} violates strict chronology: "
                f"train_start={tr_start.isoformat()}, train_end={tr_end.isoformat()}, "
                f"purge_end={p_end.isoformat()}, test_start={te_start.isoformat()}, test_end={te_end.isoformat()}."
            )
        if prev_test_end is not None and te_start < prev_test_end:
            failures.append(
                f"Fold {fold.fold_index} test_start_utc {te_start.isoformat()} precedes "
                f"prior fold test_end_utc {prev_test_end.isoformat()}."
            )
        prev_test_end = te_end

    checks_run += 1
    preds_by_fold: dict[int, list[PredictionRecord]] = {}
    seen_test_event_ids: set[UUID] = set()
    for pred in predictions:
        preds_by_fold.setdefault(pred.fold_index, []).append(pred)
        if pred.event_id in seen_test_event_ids:
            failures.append(f"Event {pred.event_id} appears in multiple test predictions.")
        seen_test_event_ids.add(pred.event_id)

    for fold in folds:
        fold_preds = preds_by_fold.get(fold.fold_index, [])
        test_ids = {p.event_id for p in fold_preds}
        tr_end = ensure_utc(fold.train_end_utc)
        te_start = ensure_utc(fold.test_start_utc)
        if fold_train_events is not None and fold.fold_index in fold_train_events:
            train_ids = {e.event_id for e in fold_train_events[fold.fold_index]}
            overlap = train_ids & test_ids
            if overlap:
                failures.append(f"Fold {fold.fold_index} has {len(overlap)} overlapping train/test event_ids.")
        else:
            eligible_train_ids = {
                r.event_id for r in feature_rows if ensure_utc(r.event_anchor_utc) <= tr_end and r.y_true is not None
            }
            overlap = eligible_train_ids & test_ids
            if overlap:
                failures.append(f"Fold {fold.fold_index} has {len(overlap)} overlapping train/test event_ids.")
        for pred in fold_preds:
            p_anchor = ensure_utc(pred.event_anchor_utc)
            if p_anchor < te_start:
                failures.append(
                    f"Fold {fold.fold_index} prediction event {pred.event_id} anchor "
                    f"{p_anchor.isoformat()} precedes test_start_utc {te_start.isoformat()}."
                )

    checks_run += 1
    future_pred_count = 0
    for pred in predictions:
        if ensure_utc(pred.features_as_of_utc) > ensure_utc(pred.event_anchor_utc):
            future_pred_count += 1
    if future_pred_count > 0:
        failures.append(f"{future_pred_count} prediction(s) have features_as_of_utc > event_anchor_utc.")

    future_row_count = 0
    for row in feature_rows:
        anchor = ensure_utc(row.event_anchor_utc)
        if ensure_utc(row.features_as_of_utc) > anchor or ensure_utc(row.max_source_ts_utc) > anchor:
            future_row_count += 1
    if future_row_count > 0:
        failures.append(f"{future_row_count} feature_row(s) have future feature timestamps > event_anchor_utc.")

    checks_run += 1
    buffer_sessions = config.purge_sessions + config.embargo_sessions
    for fold in folds:
        te_start = ensure_utc(fold.test_start_utc)
        tr_start = ensure_utc(fold.train_start_utc)
        tr_end = ensure_utc(fold.train_end_utc)
        required_cutoff = subtract_trading_sessions_utc(te_start, buffer_sessions)
        if tr_end > required_cutoff:
            failures.append(
                f"Fold {fold.fold_index} train_end_utc {tr_end.isoformat()} exceeds purge+embargo cutoff "
                f"{required_cutoff.isoformat()}."
            )
        if add_trading_sessions_utc(tr_end, config.horizon_days) > te_start:
            failures.append(
                f"Fold {fold.fold_index} train_end_utc {tr_end.isoformat()} + horizon_days={config.horizon_days} "
                f"overlaps test_start_utc {te_start.isoformat()}."
            )
        if fold_train_events is not None and fold.fold_index in fold_train_events:
            violating = [
                e.event_id
                for e in fold_train_events[fold.fold_index]
                if ensure_utc(e.event_anchor_utc) > required_cutoff
            ]
            if violating:
                failures.append(
                    f"Fold {fold.fold_index} has {len(violating)} training sample(s) inside purge+embargo buffer."
                )
        elif feature_rows:
            labeled_pre_test = [
                r
                for r in feature_rows
                if r.y_true is not None and tr_start <= ensure_utc(r.event_anchor_utc) < te_start
            ]
            expected_purged = sum(
                1 for r in labeled_pre_test if ensure_utc(r.event_anchor_utc) > required_cutoff
            )
            if expected_purged > 0 and fold.n_purged < expected_purged:
                failures.append(
                    f"Fold {fold.fold_index} n_purged={fold.n_purged} is less than "
                    f"expected_purged={expected_purged} inside purge+embargo buffer."
                )

    return LeakageAuditReport(
        passed=len(failures) == 0,
        checks_run=checks_run,
        failures=failures,
        details={
            "n_folds": len(folds),
            "n_predictions": len(predictions),
            "n_feature_rows": len(feature_rows),
            "purge_sessions": config.purge_sessions,
            "embargo_sessions": config.embargo_sessions,
            "horizon_days": config.horizon_days,
        },
    )


class PurgedWalkForwardValidator:
    """Expanding-window walk-forward validator with strict trading-session purge and embargo."""

    def __init__(self, l2_alpha_ols: float = 1e-4, l2_alpha_logit: float = 1e-2) -> None:
        self.l2_alpha_ols = l2_alpha_ols
        self.l2_alpha_logit = l2_alpha_logit

    def _build_folds(
        self,
        sorted_rows: Sequence[EventFeatureRow],
        config: ValidationConfig,
    ) -> list[tuple[int, list[EventFeatureRow], list[EventFeatureRow], int, datetime]]:
        grouped_by_ts: list[tuple[datetime, list[EventFeatureRow]]] = []
        for row in sorted_rows:
            ts = ensure_utc(row.event_anchor_utc)
            if grouped_by_ts and grouped_by_ts[-1][0] == ts:
                grouped_by_ts[-1][1].append(row)
            else:
                grouped_by_ts.append((ts, [row]))

        buffer_sessions = config.purge_sessions + config.embargo_sessions
        first_feasible_group_idx: int | None = None
        for g_idx, (test_ts, _) in enumerate(grouped_by_ts):
            cutoff_utc = subtract_trading_sessions_utc(test_ts, buffer_sessions)
            eligible = [
                r
                for ts_g, grp in grouped_by_ts[:g_idx]
                if ts_g <= cutoff_utc
                for r in grp
                if r.y_true is not None and add_trading_sessions_utc(ts_g, config.horizon_days) <= test_ts
            ]
            distinct_ts = {r.event_anchor_utc for r in eligible}
            if len(eligible) >= config.min_train_events and len(distinct_ts) >= 2:
                first_feasible_group_idx = g_idx
                break

        if first_feasible_group_idx is None:
            raise ValueError(
                f"Insufficient training events satisfying min_train_events={config.min_train_events} "
                f"after purge+embargo ({buffer_sessions} sessions)."
            )

        remaining_groups = grouped_by_ts[first_feasible_group_idx:]
        if len(remaining_groups) < 2 * config.n_splits:
            raise ValueError(
                f"Insufficient distinct test timestamps ({len(remaining_groups)}) for "
                f"n_splits={config.n_splits} (requires at least 2 distinct timestamps per fold)."
            )

        total_test_events = sum(len(grp) for _, grp in remaining_groups)
        target_per_fold = total_test_events / float(config.n_splits)

        fold_specs: list[tuple[int, list[EventFeatureRow], list[EventFeatureRow], int, datetime]] = []
        cursor = 0
        for fold_idx in range(config.n_splits):
            if fold_idx == config.n_splits - 1:
                end_g = len(remaining_groups)
            else:
                remaining_folds_after = config.n_splits - 1 - fold_idx
                max_end_g = len(remaining_groups) - 2 * remaining_folds_after
                end_g = cursor
                acc_count = 0
                while end_g < max_end_g and (end_g - cursor < 2 or acc_count < target_per_fold):
                    acc_count += len(remaining_groups[end_g][1])
                    end_g += 1

            test_slice = remaining_groups[cursor:end_g]
            if len(test_slice) < 2:
                raise ValueError(f"Fold {fold_idx} has fewer than 2 distinct test timestamps.")

            test_start_utc = test_slice[0][0]
            test_events = [r for _, grp in test_slice for r in grp]
            cutoff_utc = subtract_trading_sessions_utc(test_start_utc, buffer_sessions)

            abs_start_g = first_feasible_group_idx + cursor
            train_raw = [
                r for _, grp in grouped_by_ts[:abs_start_g] for r in grp if r.y_true is not None
            ]
            train_effective = [
                r
                for r in train_raw
                if r.event_anchor_utc <= cutoff_utc
                and add_trading_sessions_utc(r.event_anchor_utc, config.horizon_days) <= test_start_utc
            ]
            n_purged = len(train_raw) - len(train_effective)
            if len(train_effective) < config.min_train_events:
                raise ValueError(
                    f"Fold {fold_idx} effective train size {len(train_effective)} < "
                    f"min_train_events={config.min_train_events}."
                )

            fold_specs.append((fold_idx, train_effective, test_events, n_purged, cutoff_utc))
            cursor = end_g

        return fold_specs

    def run(
        self,
        feature_rows: Sequence[EventFeatureRow],
        config: ValidationConfig,
        run_id: UUID | None = None,
    ) -> WalkForwardSummary:
        """Execute expanding purged walk-forward validation and return results with leakage audit."""
        if not feature_rows:
            raise ValueError("Cannot run walk-forward validation on an empty feature matrix.")

        resolved_run_id = run_id or uuid4()
        sorted_rows = sorted(
            feature_rows,
            key=lambda r: (ensure_utc(r.event_anchor_utc), r.event_id),
        )
        feature_names = tuple(sorted(sorted_rows[0].features.keys()))

        fold_specs = self._build_folds(sorted_rows, config)
        folds: list[FoldResult] = []
        predictions: list[PredictionRecord] = []
        fold_train_map: dict[int, list[EventFeatureRow]] = {}

        for fold_idx, train_effective, test_events, n_purged, _cutoff_utc in fold_specs:
            fold_train_map[fold_idx] = train_effective
            x_train = _extract_feature_matrix(train_effective, feature_names)
            y_train = np.array([float(r.y_true) for r in train_effective if r.y_true is not None], dtype=np.float64)
            x_test = _extract_feature_matrix(test_events, feature_names)

            mean, scale = _fit_train_scaler(x_train)
            x_train_scaled = (x_train - mean) / scale
            x_test_scaled = (x_test - mean) / scale

            if config.model_family == "OLS_LINEAR":
                y_pred_arr, coeffs = _fit_predict_ols(
                    x_train_scaled,
                    y_train,
                    x_test_scaled,
                    feature_names,
                    l2_alpha=self.l2_alpha_ols,
                )
                y_prob_arr: NDArray[np.float64] | None = None
            else:
                y_pred_arr, y_prob_arr, coeffs = _fit_predict_logit(
                    x_train_scaled,
                    y_train,
                    x_test_scaled,
                    feature_names,
                    l2_alpha=self.l2_alpha_logit,
                )

            eval_pairs = [(i, float(r.y_true)) for i, r in enumerate(test_events) if r.y_true is not None]
            eval_indices = [i for i, _ in eval_pairs]
            y_test_eval = np.array([val for _, val in eval_pairs], dtype=np.float64)
            y_pred_eval = y_pred_arr[eval_indices] if eval_indices else np.empty(0, dtype=np.float64)

            if config.model_family == "OLS_LINEAR":
                fold_metrics = _compute_regression_metrics(y_test_eval, y_pred_eval)
            else:
                assert y_prob_arr is not None
                y_prob_eval = y_prob_arr[eval_indices] if eval_indices else np.empty(0, dtype=np.float64)
                fold_metrics = _compute_classification_metrics(y_test_eval, y_pred_eval, y_prob_eval)

            train_start_utc = min(r.event_anchor_utc for r in train_effective)
            train_end_utc = max(r.event_anchor_utc for r in train_effective)
            test_start_utc = min(r.event_anchor_utc for r in test_events)
            test_end_utc = max(r.event_anchor_utc for r in test_events)
            embargo_start = subtract_trading_sessions_utc(test_start_utc, config.embargo_sessions)
            purge_end_utc = min(test_start_utc, max(train_end_utc, embargo_start))

            folds.append(
                FoldResult(
                    fold_index=fold_idx,
                    train_start_utc=train_start_utc,
                    train_end_utc=train_end_utc,
                    purge_end_utc=purge_end_utc,
                    test_start_utc=test_start_utc,
                    test_end_utc=test_end_utc,
                    n_train_raw=len(train_effective) + n_purged,
                    n_purged=n_purged,
                    n_train_effective=len(train_effective),
                    n_test=len(test_events),
                    metrics=fold_metrics,
                    coefficients=coeffs,
                )
            )

            for idx, row in enumerate(test_events):
                predictions.append(
                    PredictionRecord(
                        fold_index=fold_idx,
                        event_id=row.event_id,
                        entity_id=row.entity_id,
                        market=row.market,
                        event_anchor_utc=row.event_anchor_utc,
                        horizon_days=row.horizon_days,
                        y_true=row.y_true,
                        y_pred=float(y_pred_arr[idx]),
                        y_prob=float(y_prob_arr[idx]) if y_prob_arr is not None else None,
                        features_as_of_utc=row.features_as_of_utc,
                        features=dict(row.features),
                    )
                )

        eval_preds = [p for p in predictions if p.y_true is not None]
        all_y_true = np.array([float(p.y_true) for p in eval_preds if p.y_true is not None], dtype=np.float64)
        all_y_pred = np.array([p.y_pred for p in eval_preds], dtype=np.float64)
        if config.model_family == "OLS_LINEAR":
            overall_metrics = _compute_regression_metrics(all_y_true, all_y_pred)
        else:
            all_y_prob = np.array(
                [float(p.y_prob) if p.y_prob is not None else p.y_pred for p in eval_preds],
                dtype=np.float64,
            )
            overall_metrics = _compute_classification_metrics(all_y_true, all_y_pred, all_y_prob)
        overall_metrics["n_folds"] = float(len(folds))

        audit = run_leakage_audit(
            config=config,
            folds=folds,
            predictions=predictions,
            feature_rows=sorted_rows,
            fold_train_events=fold_train_map,
        )

        return WalkForwardSummary(
            run_id=resolved_run_id,
            config=config,
            folds=folds,
            predictions=predictions,
            overall_metrics=overall_metrics,
            leakage_audit=audit,
        )

    def run_and_persist(
        self,
        session: Session,
        feature_rows: Sequence[EventFeatureRow],
        config: ValidationConfig,
        run_id: UUID | None = None,
    ) -> WalkForwardSummary:
        """Execute walk-forward validation and persist run, fold, and prediction rows to MariaDB."""
        summary = self.run(feature_rows=feature_rows, config=config, run_id=run_id)
        persist_walk_forward_run(
            session=session,
            run_id=summary.run_id,
            config=summary.config,
            folds=summary.folds,
            predictions=summary.predictions,
            overall_metrics=summary.overall_metrics,
            leakage_audit=summary.leakage_audit,
        )
        return summary
