from collections.abc import Sequence
from datetime import datetime
from typing import Any, Literal
from uuid import UUID, uuid4

import numpy as np
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy.orm import Session

from pit_research.db.models import ValidationExperimentRun, ValidationFoldResult
from pit_research.db.temporal import ensure_utc
from validation.baselines import ModelType, fit_and_predict_fold
from validation.features import (
    MODEL_FEATURE_GROUPS,
    STEP3_FEATURE_VERSION,
    ExperimentCode,
    Step3EventSample,
    ValidationTargetName,
    get_feature_registry_dicts,
    load_step3_feature_dataset,
)
from validation.leakage_guard import (
    LeakageViolation,
    PreprocessorFitProvenance,
    Step3LeakageAuditReport,
    audit_walk_forward_folds,
    filter_contaminated_samples,
)
from validation.metrics import compare_against_baselines, compute_step3_metrics
from validation.splitter import ExpandingPurgedSplitter, SplitConfig

STEP3_VALIDATION_VERSION = "step3_val_v1.0.0"


class Step3ExperimentConfig(BaseModel):
    model_config = ConfigDict(frozen=True)

    experiment_code: ExperimentCode
    model_type: ModelType
    target_name: ValidationTargetName = "T5_MARKET_CAR"
    horizon_days: int = 5
    n_splits: int = 5
    min_train_events: int = 300
    embargo_sessions: int = 5
    feature_spec_version: str = STEP3_FEATURE_VERSION
    calculation_version: str = STEP3_VALIDATION_VERSION


class Step3FoldSummary(BaseModel):
    model_config = ConfigDict(frozen=True)

    fold_index: int
    train_start_utc: datetime
    train_end_utc: datetime
    purge_cutoff_utc: datetime
    embargo_end_utc: datetime
    test_start_utc: datetime
    test_end_utc: datetime
    n_train_raw: int
    n_purged: int
    n_embargoed: int
    n_train_effective: int
    n_test: int
    n_positive: int
    n_negative: int
    metrics: dict[str, float | int | str | None] = Field(default_factory=dict)
    provenance: PreprocessorFitProvenance
    coefficients: dict[str, float] = Field(default_factory=dict)


class Step3PredictionOutput(BaseModel):
    model_config = ConfigDict(frozen=True)

    fold_index: int
    event_id: UUID
    entity_id: UUID
    market: Literal["US", "IN"]
    prediction_as_of_utc: datetime
    feature_as_of_utc: datetime
    y_true: float
    y_pred: float
    y_prob: float | None = None


class Step3ExperimentSummary(BaseModel):
    model_config = ConfigDict(frozen=True)

    run_id: UUID
    config: Step3ExperimentConfig
    feature_names: tuple[str, ...]
    folds: list[Step3FoldSummary] = Field(default_factory=list)
    predictions: list[Step3PredictionOutput] = Field(default_factory=list)
    aggregate_metrics: dict[str, float | int | str | None] = Field(default_factory=dict)
    leakage_audit: Step3LeakageAuditReport
    rejected_contaminations: list[LeakageViolation] = Field(default_factory=list)


class Step3SuiteSummary(BaseModel):
    model_config = ConfigDict(frozen=True)

    experiments: dict[str, Step3ExperimentSummary] = Field(default_factory=dict)
    logit_experiments: dict[str, Step3ExperimentSummary] = Field(default_factory=dict)
    baseline_comparison: dict[str, dict[str, float | int | str | None]] = Field(default_factory=dict)
    dataset_total_events: int
    dataset_labeled_events: int


class Step3PurgedWalkForwardEngine:
    def __init__(self, *, splitter: ExpandingPurgedSplitter | None = None) -> None:
        self.splitter = splitter or ExpandingPurgedSplitter()

    def run_experiment(
        self,
        samples: Sequence[Step3EventSample],
        config: Step3ExperimentConfig,
        *,
        run_id: UUID | None = None,
        strict_leakage: bool = False,
    ) -> Step3ExperimentSummary:
        resolved_run_id = run_id or uuid4()
        target_samples: list[Step3EventSample] = []
        for s in samples:
            if s.result_status != "COMPLETE" or s.market_car_t5 is None:
                continue
            y_val = (
                float(s.market_car_t5)
                if config.target_name == "T5_MARKET_CAR"
                else (1.0 if s.market_car_t5 > 0.0 else 0.0)
            )
            target_samples.append(s.model_copy(update={"target_name": config.target_name, "y_true": y_val}))

        clean_samples, rejected_violations = filter_contaminated_samples(target_samples, strict=strict_leakage)
        split_cfg = SplitConfig(
            n_splits=config.n_splits,
            min_train_events=config.min_train_events,
            embargo_sessions=config.embargo_sessions,
        )
        fold_splits = self.splitter.split(clean_samples, split_cfg)
        feature_names = MODEL_FEATURE_GROUPS[config.experiment_code]
        is_binary = config.model_type == "LOGIT_BINARY"

        folds_out: list[Step3FoldSummary] = []
        preds_out: list[Step3PredictionOutput] = []
        folds_audit_input: list[
            tuple[int, Sequence[Step3EventSample], Sequence[Step3EventSample], datetime, datetime]
        ] = []
        preds_by_fold_audit: dict[int, list[tuple[UUID, datetime, datetime, float]]] = {}
        prov_by_fold_audit: dict[int, PreprocessorFitProvenance] = {}

        all_test_samples: list[Step3EventSample] = []
        all_y_true: list[float] = []
        all_y_pred: list[float] = []
        all_y_prob: list[float] = []

        for fs in fold_splits:
            y_pred_arr, y_prob_arr, coeffs, prov = fit_and_predict_fold(
                model_type=config.model_type,
                feature_names=feature_names,
                train_samples=fs.train_samples,
                test_samples=fs.test_samples,
                fold_index=fs.fold_index,
                embargo_sessions=config.embargo_sessions,
            )
            y_test_arr = np.array([float(s.y_true) for s in fs.test_samples if s.y_true is not None], dtype=np.float64)
            fold_metrics = compute_step3_metrics(
                test_samples=fs.test_samples,
                y_true=y_test_arr,
                y_pred=y_pred_arr,
                y_prob=y_prob_arr,
                is_binary=is_binary,
            )

            pos_cnt = int(fold_metrics["positive_count"] or 0)
            neg_cnt = int(fold_metrics["negative_count"] or 0)
            folds_out.append(
                Step3FoldSummary(
                    fold_index=fs.fold_index,
                    train_start_utc=fs.train_start_utc,
                    train_end_utc=fs.train_end_utc,
                    purge_cutoff_utc=fs.purge_cutoff_utc,
                    embargo_end_utc=fs.embargo_end_utc,
                    test_start_utc=fs.test_start_utc,
                    test_end_utc=fs.test_end_utc,
                    n_train_raw=fs.n_train_raw,
                    n_purged=fs.n_purged,
                    n_embargoed=fs.n_embargoed,
                    n_train_effective=fs.n_train_effective,
                    n_test=fs.n_test,
                    n_positive=pos_cnt,
                    n_negative=neg_cnt,
                    metrics=fold_metrics,
                    provenance=prov,
                    coefficients=coeffs,
                )
            )
            folds_audit_input.append(
                (fs.fold_index, fs.train_samples, fs.test_samples, fs.purge_cutoff_utc, fs.embargo_end_utc)
            )
            prov_by_fold_audit[fs.fold_index] = prov
            fold_pred_audit: list[tuple[UUID, datetime, datetime, float]] = []

            for i, ts_sample in enumerate(fs.test_samples):
                yt = float(ts_sample.y_true if ts_sample.y_true is not None else 0.0)
                yp = float(y_pred_arr[i])
                ypr = float(y_prob_arr[i]) if y_prob_arr is not None else None
                preds_out.append(
                    Step3PredictionOutput(
                        fold_index=fs.fold_index,
                        event_id=ts_sample.event_id,
                        entity_id=ts_sample.entity_id,
                        market=ts_sample.market,
                        prediction_as_of_utc=ensure_utc(ts_sample.prediction_as_of_utc),
                        feature_as_of_utc=ensure_utc(ts_sample.feature_as_of_utc),
                        y_true=yt,
                        y_pred=yp,
                        y_prob=ypr,
                    )
                )
                fold_pred_audit.append(
                    (
                        ts_sample.event_id,
                        ensure_utc(ts_sample.prediction_as_of_utc),
                        ensure_utc(ts_sample.feature_as_of_utc),
                        yp,
                    )
                )
                all_test_samples.append(ts_sample)
                all_y_true.append(yt)
                all_y_pred.append(yp)
                if ypr is not None:
                    all_y_prob.append(ypr)
            preds_by_fold_audit[fs.fold_index] = fold_pred_audit

        agg_metrics = compute_step3_metrics(
            test_samples=all_test_samples,
            y_true=np.asarray(all_y_true, dtype=np.float64),
            y_pred=np.asarray(all_y_pred, dtype=np.float64),
            y_prob=np.asarray(all_y_prob, dtype=np.float64) if all_y_prob else None,
            is_binary=is_binary,
        )
        agg_metrics["n_folds"] = len(folds_out)
        agg_metrics["total_purged"] = sum(f.n_purged for f in folds_out)
        agg_metrics["total_embargoed"] = sum(f.n_embargoed for f in folds_out)

        audit = audit_walk_forward_folds(
            folds_data=folds_audit_input,
            predictions_by_fold=preds_by_fold_audit,
            provenance_by_fold=prov_by_fold_audit,
            all_samples=clean_samples,
            embargo_sessions=config.embargo_sessions,
        )

        return Step3ExperimentSummary(
            run_id=resolved_run_id,
            config=config,
            feature_names=feature_names,
            folds=folds_out,
            predictions=preds_out,
            aggregate_metrics=agg_metrics,
            leakage_audit=audit,
            rejected_contaminations=rejected_violations,
        )

    def run_suite(
        self,
        samples: Sequence[Step3EventSample],
        *,
        n_splits: int = 5,
        min_train_events: int = 300,
        embargo_sessions: int = 5,
        include_logit: bool = True,
        calculation_version: str = STEP3_VALIDATION_VERSION,
    ) -> Step3SuiteSummary:
        specs: tuple[tuple[ExperimentCode, ModelType], ...] = (
            ("MODEL_0", "ZERO_BASELINE"),
            ("MODEL_1", "HIST_MEAN_BASELINE"),
            ("MODEL_2", "RIDGE"),
            ("MODEL_3", "RIDGE"),
            ("MODEL_4", "RIDGE"),
            ("MODEL_5", "RIDGE"),
        )
        experiments: dict[str, Step3ExperimentSummary] = {}
        agg_by_exp: dict[str, dict[str, float | int | str | None]] = {}
        fold_metrics_by_exp: dict[str, list[dict[str, float | int | str | None]]] = {}

        for code, mtype in specs:
            cfg = Step3ExperimentConfig(
                experiment_code=code,
                model_type=mtype,
                target_name="T5_MARKET_CAR",
                n_splits=n_splits,
                min_train_events=min_train_events,
                embargo_sessions=embargo_sessions,
                calculation_version=calculation_version,
            )
            res = self.run_experiment(samples, cfg)
            experiments[code] = res
            agg_by_exp[code] = res.aggregate_metrics
            fold_metrics_by_exp[code] = [f.metrics for f in res.folds]

        logit_exps: dict[str, Step3ExperimentSummary] = {}
        if include_logit:
            for code in ("MODEL_2", "MODEL_3", "MODEL_4", "MODEL_5"):
                typed_code: ExperimentCode = code
                cfg = Step3ExperimentConfig(
                    experiment_code=typed_code,
                    model_type="LOGIT_BINARY",
                    target_name="T5_DIRECTION",
                    n_splits=n_splits,
                    min_train_events=min_train_events,
                    embargo_sessions=embargo_sessions,
                    calculation_version=calculation_version,
                )
                logit_exps[code] = self.run_experiment(samples, cfg)

        comparison = compare_against_baselines(
            experiment_results=agg_by_exp,
            fold_metrics_by_exp=fold_metrics_by_exp,
        )
        labeled_cnt = sum(1 for s in samples if s.result_status == "COMPLETE" and s.market_car_t5 is not None)
        return Step3SuiteSummary(
            experiments=experiments,
            logit_experiments=logit_exps,
            baseline_comparison=comparison,
            dataset_total_events=len(samples),
            dataset_labeled_events=labeled_cnt,
        )

    def persist_suite(self, session: Session, suite: Step3SuiteSummary) -> list[UUID]:
        persisted_ids: list[UUID] = []
        all_runs = list(suite.experiments.values()) + list(suite.logit_experiments.values())
        for exp in all_runs:
            comp_payload: dict[str, Any] = {}
            if exp.config.experiment_code in suite.baseline_comparison and exp.config.target_name == "T5_MARKET_CAR":
                comp_payload = dict(suite.baseline_comparison[exp.config.experiment_code])

            run_row = ValidationExperimentRun(
                run_id=exp.run_id,
                experiment_code=exp.config.experiment_code,
                model_type=exp.config.model_type,
                target_name=exp.config.target_name,
                horizon_days=exp.config.horizon_days,
                embargo_sessions=exp.config.embargo_sessions,
                min_train_events=exp.config.min_train_events,
                feature_spec_version=exp.config.feature_spec_version,
                calculation_version=exp.config.calculation_version,
                feature_names_json=list(exp.feature_names),
                feature_registry_json=get_feature_registry_dicts(exp.feature_names),
                aggregate_metrics_json=dict(exp.aggregate_metrics),
                baseline_comparison_json=comp_payload,
                leakage_audit_passed=exp.leakage_audit.passed,
                leakage_audit_json=exp.leakage_audit.model_dump(mode="json"),
            )
            session.add(run_row)
            session.flush()

            for fold in exp.folds:
                session.add(
                    ValidationFoldResult(
                        fold_id=uuid4(),
                        run_id=exp.run_id,
                        fold_index=fold.fold_index,
                        train_start_utc=fold.train_start_utc,
                        train_end_utc=fold.train_end_utc,
                        purge_cutoff_utc=fold.purge_cutoff_utc,
                        embargo_end_utc=fold.embargo_end_utc,
                        test_start_utc=fold.test_start_utc,
                        test_end_utc=fold.test_end_utc,
                        n_train_raw=fold.n_train_raw,
                        n_purged=fold.n_purged,
                        n_embargoed=fold.n_embargoed,
                        n_train_effective=fold.n_train_effective,
                        n_test=fold.n_test,
                        n_positive=fold.n_positive,
                        n_negative=fold.n_negative,
                        metrics_json=dict(fold.metrics),
                        scaler_stats_json={
                            "means": fold.provenance.scaler_means,
                            "stds": fold.provenance.scaler_stds,
                        },
                        selected_alpha=fold.provenance.selected_alpha,
                        coefficients_json=dict(fold.coefficients),
                    )
                )
            persisted_ids.append(exp.run_id)
        session.flush()
        return persisted_ids

    def run_and_persist_from_db(
        self,
        session: Session,
        *,
        market: Literal["US", "IN"] | None = None,
        n_splits: int = 5,
        min_train_events: int = 300,
        embargo_sessions: int = 5,
        calculation_version: str = STEP3_VALIDATION_VERSION,
    ) -> Step3SuiteSummary:
        samples = load_step3_feature_dataset(
            session,
            horizon_days=5,
            target_name="T5_MARKET_CAR",
            market=market,
            include_incomplete=True,
        )
        suite = self.run_suite(
            samples,
            n_splits=n_splits,
            min_train_events=min_train_events,
            embargo_sessions=embargo_sessions,
            calculation_version=calculation_version,
        )
        self.persist_suite(session, suite)
        return suite
