from collections import Counter
from collections.abc import Mapping, Sequence
from datetime import datetime
from math import isfinite
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from pit_research.db.temporal import ensure_utc
from validation.features import STEP3_FEATURE_REGISTRY, Step3EventSample


class LeakageViolationError(ValueError):
    pass


class LeakageViolation(BaseModel):
    model_config = ConfigDict(frozen=True)

    code: str
    event_id: UUID | None = None
    fold_index: int | None = None
    table_name: str = ""
    record_id: str = ""
    detail: str
    observed_ts_utc: datetime | None = None
    cutoff_ts_utc: datetime | None = None


class PreprocessorFitProvenance(BaseModel):
    model_config = ConfigDict(frozen=True)

    fold_index: int
    fit_event_ids: tuple[UUID, ...]
    max_fit_anchor_utc: datetime
    max_fit_label_available_utc: datetime
    inner_cv_max_label_utc: datetime | None = None
    scaler_means: dict[str, float] = Field(default_factory=dict)
    scaler_stds: dict[str, float] = Field(default_factory=dict)
    selected_alpha: float | None = None


class FeatureAvailabilityAudit(BaseModel):
    model_config = ConfigDict(frozen=True)

    total_events: int
    total_source_records: int
    passed: bool
    violations: list[LeakageViolation] = Field(default_factory=list)
    table_counts: dict[str, int] = Field(default_factory=dict)
    feature_registry_count: int = len(STEP3_FEATURE_REGISTRY)


class Step3LeakageAuditReport(BaseModel):
    model_config = ConfigDict(frozen=True)

    passed: bool
    checks_run: int
    failures: list[str] = Field(default_factory=list)
    violations: list[LeakageViolation] = Field(default_factory=list)
    feature_availability_audit: FeatureAvailabilityAudit
    details: dict[str, Any] = Field(default_factory=dict)


def validate_event_sample_availability(sample: Step3EventSample) -> list[LeakageViolation]:
    violations: list[LeakageViolation] = []
    pred_ts = ensure_utc(sample.prediction_as_of_utc)
    feat_ts = ensure_utc(sample.feature_as_of_utc)
    ev_start = ensure_utc(sample.event_start_utc)

    if sample.result_status == "LOOKAHEAD_REJECTED":
        violations.append(
            LeakageViolation(
                code="LOOKAHEAD_REJECTED_LABEL",
                event_id=sample.event_id,
                table_name="event_study_results",
                record_id=str(sample.event_id),
                detail="Event study record carries LOOKAHEAD_REJECTED status.",
                observed_ts_utc=ev_start,
                cutoff_ts_utc=pred_ts,
            )
        )

    if feat_ts > pred_ts:
        violations.append(
            LeakageViolation(
                code="FUTURE_FEATURE_TIMESTAMP",
                event_id=sample.event_id,
                table_name="feature_matrix",
                record_id=str(sample.event_id),
                detail=(
                    f"feature_as_of_utc {feat_ts.isoformat()} exceeds "
                    f"prediction_as_of_utc {pred_ts.isoformat()}."
                ),
                observed_ts_utc=feat_ts,
                cutoff_ts_utc=pred_ts,
            )
        )

    if ev_start > pred_ts:
        violations.append(
            LeakageViolation(
                code="FUTURE_EVENT_START",
                event_id=sample.event_id,
                table_name="filings",
                record_id=str(sample.event_id),
                detail=(
                    f"event_start_utc {ev_start.isoformat()} exceeds "
                    f"prediction_as_of_utc {pred_ts.isoformat()}."
                ),
                observed_ts_utc=ev_start,
                cutoff_ts_utc=pred_ts,
            )
        )

    for src in sample.feature_sources:
        avail_ts = ensure_utc(src.available_at_utc)
        if avail_ts > pred_ts:
            violations.append(
                LeakageViolation(
                    code="FUTURE_SOURCE_RECORD",
                    event_id=sample.event_id,
                    table_name=src.table_name,
                    record_id=src.record_id,
                    detail=(
                        f"{src.table_name} record {src.record_id} available_at_utc "
                        f"{avail_ts.isoformat()} > prediction_as_of_utc {pred_ts.isoformat()}."
                    ),
                    observed_ts_utc=avail_ts,
                    cutoff_ts_utc=pred_ts,
                )
            )
        if src.source_published_at_utc is not None:
            pub_ts = ensure_utc(src.source_published_at_utc)
            if pub_ts > pred_ts:
                violations.append(
                    LeakageViolation(
                        code="FUTURE_PUBLICATION_TIMESTAMP",
                        event_id=sample.event_id,
                        table_name=src.table_name,
                        record_id=src.record_id,
                        detail=(
                            f"{src.table_name} record {src.record_id} source_published_at_utc "
                            f"{pub_ts.isoformat()} > prediction_as_of_utc {pred_ts.isoformat()}."
                        ),
                        observed_ts_utc=pub_ts,
                        cutoff_ts_utc=pred_ts,
                    )
                )

    return violations


def audit_feature_availability(samples: Sequence[Step3EventSample]) -> FeatureAvailabilityAudit:
    all_violations: list[LeakageViolation] = []
    table_counts: Counter[str] = Counter()
    total_src = 0
    for s in samples:
        total_src += len(s.feature_sources)
        for src in s.feature_sources:
            table_counts[src.table_name] += 1
        all_violations.extend(validate_event_sample_availability(s))
    return FeatureAvailabilityAudit(
        total_events=len(samples),
        total_source_records=total_src,
        passed=len(all_violations) == 0,
        violations=all_violations,
        table_counts=dict(sorted(table_counts.items())),
    )


def filter_contaminated_samples(
    samples: Sequence[Step3EventSample],
    *,
    strict: bool = False,
) -> tuple[list[Step3EventSample], list[LeakageViolation]]:
    clean: list[Step3EventSample] = []
    rejected: list[LeakageViolation] = []
    for sample in samples:
        v = validate_event_sample_availability(sample)
        if v:
            if strict:
                raise LeakageViolationError(v[0].detail)
            rejected.extend(v)
        else:
            clean.append(sample)
    return clean, rejected


def audit_walk_forward_folds(
    *,
    folds_data: Sequence[tuple[int, Sequence[Step3EventSample], Sequence[Step3EventSample], datetime, datetime]],
    predictions_by_fold: Mapping[int, Sequence[tuple[UUID, datetime, datetime, float]]],
    provenance_by_fold: Mapping[int, PreprocessorFitProvenance],
    all_samples: Sequence[Step3EventSample],
    embargo_sessions: int,
) -> Step3LeakageAuditReport:
    avail_audit = audit_feature_availability(all_samples)
    violations: list[LeakageViolation] = list(avail_audit.violations)
    failures: list[str] = [v.detail for v in avail_audit.violations]
    checks_run = 1

    prev_test_end: datetime | None = None
    seen_test_events: set[UUID] = set()

    for fold_idx, train_eff, test_events, purge_cutoff, _embargo_end in folds_data:
        checks_run += 1
        if not train_eff or not test_events:
            failures.append(f"Fold {fold_idx} has empty train or test set.")
            continue

        train_start = min(ensure_utc(r.prediction_as_of_utc) for r in train_eff)
        train_end = max(ensure_utc(r.prediction_as_of_utc) for r in train_eff)
        test_start = min(ensure_utc(r.prediction_as_of_utc) for r in test_events)
        test_end = max(ensure_utc(r.prediction_as_of_utc) for r in test_events)

        if not (train_start < train_end <= test_start < test_end):
            msg = (
                f"Fold {fold_idx} violates strict chronology: {train_start.isoformat()} < "
                f"{train_end.isoformat()} <= {test_start.isoformat()} < {test_end.isoformat()}."
            )
            failures.append(msg)
            violations.append(LeakageViolation(code="CHRONOLOGY_VIOLATION", fold_index=fold_idx, detail=msg))

        if prev_test_end is not None and test_start < prev_test_end:
            msg = f"Fold {fold_idx} test_start {test_start.isoformat()} < prior test_end {prev_test_end.isoformat()}."
            failures.append(msg)
            violations.append(LeakageViolation(code="OVERLAPPING_TEST_FOLDS", fold_index=fold_idx, detail=msg))
        prev_test_end = test_end

        train_ids = {r.event_id for r in train_eff}
        test_ids = {r.event_id for r in test_events}
        overlap_ids = train_ids & test_ids
        if overlap_ids:
            msg = f"Fold {fold_idx} shares {len(overlap_ids)} event_id(s) between train and test."
            failures.append(msg)
            violations.append(LeakageViolation(code="TRAIN_TEST_EVENT_OVERLAP", fold_index=fold_idx, detail=msg))

        for tr in train_eff:
            lbl_end = ensure_utc(tr.label_window_end_utc)
            lbl_avail = ensure_utc(tr.label_available_at_utc)
            if lbl_end >= test_start or lbl_avail >= test_start:
                msg = (
                    f"Fold {fold_idx} training event {tr.event_id} label matures at {lbl_avail.isoformat()} "
                    f">= test_start {test_start.isoformat()}."
                )
                failures.append(msg)
                violations.append(
                    LeakageViolation(
                        code="OVERLAPPING_TRAINING_LABEL",
                        event_id=tr.event_id,
                        fold_index=fold_idx,
                        detail=msg,
                        observed_ts_utc=lbl_avail,
                        cutoff_ts_utc=test_start,
                    )
                )
            if lbl_avail > ensure_utc(purge_cutoff):
                msg = (
                    f"Fold {fold_idx} training event {tr.event_id} label_available_at_utc "
                    f"{lbl_avail.isoformat()} violates embargo/purge cutoff {ensure_utc(purge_cutoff).isoformat()}."
                )
                failures.append(msg)
                violations.append(
                    LeakageViolation(
                        code="EMBARGO_BUFFER_VIOLATION",
                        event_id=tr.event_id,
                        fold_index=fold_idx,
                        detail=msg,
                        observed_ts_utc=lbl_avail,
                        cutoff_ts_utc=ensure_utc(purge_cutoff),
                    )
                )

        prov = provenance_by_fold.get(fold_idx)
        if prov is None:
            msg = f"Fold {fold_idx} missing PreprocessorFitProvenance."
            failures.append(msg)
            violations.append(LeakageViolation(code="MISSING_FIT_PROVENANCE", fold_index=fold_idx, detail=msg))
        else:
            fit_id_set = set(prov.fit_event_ids)
            leaked_fit_ids = fit_id_set - train_ids
            if leaked_fit_ids or (fit_id_set & test_ids):
                msg = (
                    f"Fold {fold_idx} preprocessor/scaler fit included {len(leaked_fit_ids)} non-train event(s) "
                    f"or {len(fit_id_set & test_ids)} test event(s)."
                )
                failures.append(msg)
                violations.append(LeakageViolation(code="FUTURE_PREPROCESSOR_FIT", fold_index=fold_idx, detail=msg))
            if ensure_utc(prov.max_fit_anchor_utc) >= test_start:
                msg = (
                    f"Fold {fold_idx} preprocessor max_fit_anchor_utc "
                    f"{prov.max_fit_anchor_utc.isoformat()} >= test_start {test_start.isoformat()}."
                )
                failures.append(msg)
                violations.append(LeakageViolation(code="FUTURE_SCALER_ANCHOR", fold_index=fold_idx, detail=msg))
            if ensure_utc(prov.max_fit_label_available_utc) >= test_start:
                msg = (
                    f"Fold {fold_idx} preprocessor/hyperparameter label cutoff "
                    f"{prov.max_fit_label_available_utc.isoformat()} >= test_start {test_start.isoformat()}."
                )
                failures.append(msg)
                violations.append(LeakageViolation(code="FUTURE_HPARAM_SELECTION", fold_index=fold_idx, detail=msg))
            if prov.inner_cv_max_label_utc is not None and ensure_utc(prov.inner_cv_max_label_utc) >= test_start:
                msg = (
                    f"Fold {fold_idx} inner hyperparameter tuning used label at "
                    f"{prov.inner_cv_max_label_utc.isoformat()} >= test_start {test_start.isoformat()}."
                )
                failures.append(msg)
                violations.append(LeakageViolation(code="FUTURE_HPARAM_SELECTION", fold_index=fold_idx, detail=msg))

        for ev_id, pred_ts, feat_ts, y_pred in predictions_by_fold.get(fold_idx, ()):
            if ev_id in seen_test_events:
                msg = f"Event {ev_id} evaluated in multiple test folds."
                failures.append(msg)
                violations.append(LeakageViolation(code="DUPLICATE_TEST_EVENT", event_id=ev_id, detail=msg))
            seen_test_events.add(ev_id)
            if ensure_utc(feat_ts) > ensure_utc(pred_ts):
                msg = f"Prediction for {ev_id} uses feature_as_of_utc > prediction_as_of_utc."
                failures.append(msg)
                violations.append(LeakageViolation(code="FUTURE_PREDICTION_FEATURE", event_id=ev_id, detail=msg))
            if not isfinite(y_pred):
                msg = f"Prediction for {ev_id} is non-finite ({y_pred})."
                failures.append(msg)
                violations.append(LeakageViolation(code="NON_FINITE_PREDICTION", event_id=ev_id, detail=msg))

    return Step3LeakageAuditReport(
        passed=len(failures) == 0,
        checks_run=checks_run,
        failures=failures,
        violations=violations,
        feature_availability_audit=avail_audit,
        details={
            "n_folds": len(folds_data),
            "embargo_sessions": embargo_sessions,
            "total_test_events": len(seen_test_events),
        },
    )
