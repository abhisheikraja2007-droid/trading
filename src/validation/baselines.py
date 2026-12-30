from collections.abc import Sequence
from datetime import datetime
from math import isfinite
from typing import Literal

import numpy as np
from numpy.typing import NDArray
from pydantic import BaseModel, ConfigDict, Field
from scipy import optimize, special

from pit_research.db.temporal import ensure_utc
from validation.features import Step3EventSample
from validation.leakage_guard import PreprocessorFitProvenance
from validation.splitter import shift_trading_sessions_utc

ModelType = Literal["ZERO_BASELINE", "HIST_MEAN_BASELINE", "RIDGE", "LOGIT_BINARY"]
RIDGE_ALPHA_GRID: tuple[float, ...] = (0.5, 2.0, 10.0, 50.0, 200.0)


class FittedPreprocessor(BaseModel):
    model_config = ConfigDict(frozen=True)

    feature_names: tuple[str, ...]
    kept_features: tuple[str, ...]
    medians: dict[str, float] = Field(default_factory=dict)
    means: dict[str, float] = Field(default_factory=dict)
    stds: dict[str, float] = Field(default_factory=dict)
    provenance: PreprocessorFitProvenance


class TrainOnlyPreprocessor:
    def __init__(self, feature_names: Sequence[str]) -> None:
        self.feature_names = tuple(feature_names)

    def fit(
        self,
        train_samples: Sequence[Step3EventSample],
        *,
        fold_index: int,
    ) -> FittedPreprocessor:
        if not train_samples:
            raise ValueError("Cannot fit TrainOnlyPreprocessor on empty training samples.")
        fit_ids = tuple(s.event_id for s in train_samples)
        max_anchor = max(ensure_utc(s.prediction_as_of_utc) for s in train_samples)
        max_label_avail = max(ensure_utc(s.label_available_at_utc) for s in train_samples)

        if not self.feature_names:
            return FittedPreprocessor(
                feature_names=(),
                kept_features=(),
                provenance=PreprocessorFitProvenance(
                    fold_index=fold_index,
                    fit_event_ids=fit_ids,
                    max_fit_anchor_utc=max_anchor,
                    max_fit_label_available_utc=max_label_avail,
                ),
            )

        raw = np.full((len(train_samples), len(self.feature_names)), np.nan, dtype=np.float64)
        for i, sample in enumerate(train_samples):
            for j, fname in enumerate(self.feature_names):
                val = sample.features.get(fname, float("nan"))
                if val is not None and isfinite(float(val)):
                    raw[i, j] = float(val)

        medians: dict[str, float] = {}
        filled = np.zeros_like(raw)
        for j, fname in enumerate(self.feature_names):
            col = raw[:, j]
            finite_mask = np.isfinite(col)
            med = float(np.median(col[finite_mask])) if np.any(finite_mask) else 0.0
            medians[fname] = med
            filled[:, j] = np.where(finite_mask, col, med)

        means: dict[str, float] = {}
        stds: dict[str, float] = {}
        kept: list[str] = []
        for j, fname in enumerate(self.feature_names):
            col = filled[:, j]
            mu = float(np.mean(col))
            sd = float(np.std(col, ddof=0))
            means[fname] = mu
            if sd > 1e-12:
                stds[fname] = sd
                kept.append(fname)

        return FittedPreprocessor(
            feature_names=self.feature_names,
            kept_features=tuple(kept),
            medians=medians,
            means=means,
            stds=stds,
            provenance=PreprocessorFitProvenance(
                fold_index=fold_index,
                fit_event_ids=fit_ids,
                max_fit_anchor_utc=max_anchor,
                max_fit_label_available_utc=max_label_avail,
                scaler_means=means,
                scaler_stds=stds,
            ),
        )

    @staticmethod
    def transform(
        samples: Sequence[Step3EventSample],
        fitted: FittedPreprocessor,
    ) -> NDArray[np.float64]:
        if not fitted.kept_features:
            return np.zeros((len(samples), 0), dtype=np.float64)
        out = np.zeros((len(samples), len(fitted.kept_features)), dtype=np.float64)
        for i, sample in enumerate(samples):
            for j, fname in enumerate(fitted.kept_features):
                raw_val = sample.features.get(fname, float("nan"))
                val = float(raw_val) if raw_val is not None and isfinite(float(raw_val)) else fitted.medians[fname]
                out[i, j] = (val - fitted.means[fname]) / fitted.stds[fname]
        return out


def _solve_ridge(
    x_train: NDArray[np.float64],
    y_train: NDArray[np.float64],
    x_test: NDArray[np.float64],
    alpha: float,
) -> tuple[NDArray[np.float64], float, NDArray[np.float64]]:
    n_train, n_feat = x_train.shape
    if n_feat == 0:
        mean_y = float(np.mean(y_train)) if n_train > 0 else 0.0
        return np.full(x_test.shape[0], mean_y, dtype=np.float64), mean_y, np.empty(0, dtype=np.float64)
    design = np.column_stack([np.ones(n_train, dtype=np.float64), x_train])
    reg = np.diag(np.array([0.0] + [alpha] * n_feat, dtype=np.float64))
    lhs = design.T @ design + reg
    rhs = design.T @ y_train
    try:
        theta = np.linalg.solve(lhs, rhs)
    except np.linalg.LinAlgError:
        theta, _, _, _ = np.linalg.lstsq(lhs, rhs, rcond=None)
    intercept = float(theta[0])
    weights = np.asarray(theta[1:], dtype=np.float64)
    preds = intercept + x_test @ weights
    return np.asarray(preds, dtype=np.float64), intercept, weights


def _select_ridge_alpha_inner_purged(
    train_samples: Sequence[Step3EventSample],
    feature_names: tuple[str, ...],
    fold_index: int,
    embargo_sessions: int,
    alpha_grid: tuple[float, ...] = RIDGE_ALPHA_GRID,
) -> tuple[float, datetime | None]:
    if len(train_samples) < 40 or not feature_names:
        return 10.0, None
    ordered = sorted(train_samples, key=lambda s: ensure_utc(s.prediction_as_of_utc))
    split_pos = int(0.75 * len(ordered))
    split_pos = max(20, min(len(ordered) - 10, split_pos))
    inner_val_start = ensure_utc(ordered[split_pos].prediction_as_of_utc)
    inner_cutoff = shift_trading_sessions_utc(inner_val_start, -embargo_sessions)

    inner_train = [
        r
        for r in ordered[:split_pos]
        if ensure_utc(r.label_window_end_utc) < inner_val_start
        and ensure_utc(r.label_available_at_utc) <= inner_cutoff
    ]
    inner_val = [r for r in ordered[split_pos:] if r.y_true is not None]
    if len(inner_train) < 15 or len(inner_val) < 5:
        return 10.0, max(ensure_utc(r.label_available_at_utc) for r in ordered)

    prep = TrainOnlyPreprocessor(feature_names)
    fitted_inner = prep.fit(inner_train, fold_index=fold_index)
    if not fitted_inner.kept_features:
        return 10.0, max(ensure_utc(r.label_available_at_utc) for r in inner_val)

    x_in_tr = prep.transform(inner_train, fitted_inner)
    y_in_tr = np.array([float(r.y_true) for r in inner_train if r.y_true is not None], dtype=np.float64)
    x_in_val = prep.transform(inner_val, fitted_inner)
    y_in_val = np.array([float(r.y_true) for r in inner_val if r.y_true is not None], dtype=np.float64)

    best_alpha = alpha_grid[0]
    best_rmse = float("inf")
    for candidate_alpha in alpha_grid:
        val_pred, _, _ = _solve_ridge(x_in_tr, y_in_tr, x_in_val, alpha=candidate_alpha)
        rmse = float(np.sqrt(np.mean((y_in_val - val_pred) ** 2)))
        if rmse < best_rmse:
            best_rmse = rmse
            best_alpha = candidate_alpha

    max_inner_lbl = max(
        ensure_utc(r.label_available_at_utc) for r in (*inner_train, *inner_val)
    )
    return best_alpha, max_inner_lbl


def _fit_predict_logit_l2(
    x_train: NDArray[np.float64],
    y_train: NDArray[np.float64],
    x_test: NDArray[np.float64],
    l2_alpha: float = 1.0,
) -> tuple[NDArray[np.float64], NDArray[np.float64], float, NDArray[np.float64]]:
    n_train, n_feat = x_train.shape
    if n_feat == 0 or np.unique(y_train).size < 2:
        p_const = float(np.clip(np.mean(y_train), 1e-6, 1.0 - 1e-6)) if n_train > 0 else 0.5
        intercept = float(np.log(p_const / (1.0 - p_const)))
        probs = np.full(x_test.shape[0], p_const, dtype=np.float64)
        preds = np.where(probs >= 0.5, 1.0, 0.0).astype(np.float64)
        return preds, probs, intercept, np.zeros(n_feat, dtype=np.float64)

    design = np.column_stack([np.ones(n_train, dtype=np.float64), x_train])
    inv_n = 1.0 / float(n_train)

    def _obj(theta: NDArray[np.float64]) -> tuple[float, NDArray[np.float64]]:
        logits = np.clip(design @ theta, -30.0, 30.0)
        loss = float(np.mean(np.logaddexp(0.0, logits) - y_train * logits))
        reg = 0.5 * l2_alpha * inv_n * float(np.sum(theta[1:] ** 2))
        probs_tr = special.expit(logits)
        grad = (design.T @ (probs_tr - y_train)) * inv_n
        grad[1:] += (l2_alpha * inv_n) * theta[1:]
        return loss + reg, grad.astype(np.float64)

    init = np.zeros(n_feat + 1, dtype=np.float64)
    res = optimize.minimize(_obj, init, jac=True, method="L-BFGS-B")
    theta = np.asarray(res.x, dtype=np.float64)
    intercept = float(theta[0])
    weights = np.asarray(theta[1:], dtype=np.float64)
    logits_test = np.clip(intercept + x_test @ weights, -30.0, 30.0)
    probs = np.asarray(special.expit(logits_test), dtype=np.float64)
    preds = np.where(probs >= 0.5, 1.0, 0.0).astype(np.float64)
    return preds, probs, intercept, weights


def fit_and_predict_fold(
    *,
    model_type: ModelType,
    feature_names: tuple[str, ...],
    train_samples: Sequence[Step3EventSample],
    test_samples: Sequence[Step3EventSample],
    fold_index: int,
    embargo_sessions: int,
) -> tuple[
    NDArray[np.float64],
    NDArray[np.float64] | None,
    dict[str, float],
    PreprocessorFitProvenance,
]:
    y_train = np.array([float(s.y_true) for s in train_samples if s.y_true is not None], dtype=np.float64)
    prep = TrainOnlyPreprocessor(feature_names)
    fitted_prep = prep.fit(train_samples, fold_index=fold_index)

    if model_type == "ZERO_BASELINE":
        y_pred = np.zeros(len(test_samples), dtype=np.float64)
        return y_pred, None, {"intercept": 0.0}, fitted_prep.provenance

    if model_type == "HIST_MEAN_BASELINE":
        mu = float(np.mean(y_train)) if y_train.size > 0 else 0.0
        y_pred = np.full(len(test_samples), mu, dtype=np.float64)
        return y_pred, None, {"intercept": mu}, fitted_prep.provenance

    x_train = prep.transform(train_samples, fitted_prep)
    x_test = prep.transform(test_samples, fitted_prep)

    if model_type == "RIDGE":
        selected_alpha, inner_max_lbl = _select_ridge_alpha_inner_purged(
            train_samples,
            feature_names,
            fold_index=fold_index,
            embargo_sessions=embargo_sessions,
        )
        y_pred, intercept, weights = _solve_ridge(x_train, y_train, x_test, alpha=selected_alpha)
        coeffs: dict[str, float] = {"intercept": intercept}
        for name, w in zip(fitted_prep.kept_features, weights, strict=True):
            coeffs[name] = float(w)
        prov = fitted_prep.provenance.model_copy(
            update={
                "selected_alpha": selected_alpha,
                "inner_cv_max_label_utc": inner_max_lbl,
            }
        )
        return y_pred, None, coeffs, prov

    y_bin = np.where(y_train > 0.0, 1.0, 0.0).astype(np.float64)
    preds, probs, intercept, weights = _fit_predict_logit_l2(x_train, y_bin, x_test, l2_alpha=1.0)
    coeffs = {"intercept": intercept}
    for name, w in zip(fitted_prep.kept_features, weights, strict=True):
        coeffs[name] = float(w)
    prov = fitted_prep.provenance.model_copy(update={"selected_alpha": 1.0})
    return preds, probs, coeffs, prov
