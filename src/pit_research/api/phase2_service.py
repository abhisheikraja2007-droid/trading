from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from sqlalchemy import desc, func, select
from sqlalchemy.orm import Session

from pit_research.db.models import (
    Entity,
    EntityMacroExposure,
    ForensicFlag,
    ForensicRuleVersion,
    MacroFactor,
    MacroFactorObservation,
    MacroFactorSeries,
    MacroRollingExposure,
    PredictiveFoldResult,
    PredictivePrediction,
    PredictiveValidationRun,
    SecurityIdentifier,
    ValidationExperimentRun,
)


@dataclass(frozen=True, slots=True)
class ForensicQuery:
    market: Literal["ALL", "US", "IN"] = "ALL"
    category: str | None = None
    severity: str | None = None
    detection_status: str | None = None
    search: str | None = None
    page: int = 1
    page_size: int = 25


@dataclass(frozen=True, slots=True)
class MacroExposureQuery:
    market: Literal["ALL", "US", "IN"] = "ALL"
    factor_id: str | None = None
    window_sessions: int | None = None
    significant_only: bool = False
    search: str | None = None
    page: int = 1
    page_size: int = 40


def build_phase2_overview(session: Session) -> dict[str, Any]:
    total_rules = int(session.execute(select(func.count(ForensicRuleVersion.rule_uid))).scalar_one() or 0)
    total_flags = int(session.execute(select(func.count(ForensicFlag.flag_id))).scalar_one() or 0)
    triggered_flags = int(
        session.execute(
            select(func.count(ForensicFlag.flag_id)).where(ForensicFlag.detection_status == "TRIGGERED")
        ).scalar_one()
        or 0
    )
    indeterminate_flags = int(
        session.execute(
            select(func.count(ForensicFlag.flag_id)).where(
                ForensicFlag.detection_status == "INDETERMINATE_MISSING_DATA"
            )
        ).scalar_one()
        or 0
    )
    macro_series_count = int(session.execute(select(func.count(MacroFactorSeries.factor_id))).scalar_one() or 0)
    step2_factors_count = int(session.execute(select(func.count(MacroFactor.factor_id))).scalar_one() or 0)
    step2_hypotheses_count = int(session.execute(select(func.count(EntityMacroExposure.exposure_id))).scalar_one() or 0)
    macro_obs_count = int(session.execute(select(func.count(MacroFactorObservation.obs_id))).scalar_one() or 0)
    exposure_count = int(session.execute(select(func.count(MacroRollingExposure.exposure_id))).scalar_one() or 0)
    significant_exposures = int(
        session.execute(
            select(func.count(MacroRollingExposure.exposure_id)).where(MacroRollingExposure.is_significant_5pct.is_(True))
        ).scalar_one()
        or 0
    )
    val_runs = (
        session.execute(
            select(PredictiveValidationRun).order_by(desc(PredictiveValidationRun.created_at_utc)).limit(10)
        )
        .scalars()
        .all()
    )
    step3_runs_count = int(session.execute(select(func.count(ValidationExperimentRun.run_id))).scalar_one() or 0)
    leakage_clean = bool(val_runs) and all(r.leakage_audit_passed for r in val_runs)
    return {
        "source": "mariadb",
        "forensics": {
            "rule_versions": total_rules,
            "total_flags": total_flags,
            "triggered_flags": triggered_flags,
            "indeterminate_flags": indeterminate_flags,
        },
        "macro": {
            "factor_series": macro_series_count,
            "step2_factors": step2_factors_count,
            "hypotheses": step2_hypotheses_count,
            "observations": macro_obs_count,
            "exposure_intervals": exposure_count,
            "significant_5pct_intervals": significant_exposures,
        },
        "predictive": {
            "validation_runs": len(val_runs),
            "step3_experiment_runs": step3_runs_count,
            "all_leakage_audits_passed": leakage_clean,
            "latest_runs": [
                {
                    "run_id": str(r.run_id),
                    "run_name": r.run_name,
                    "target_name": r.target_name,
                    "model_family": r.model_family,
                    "horizon_days": r.horizon_days,
                    "purge_sessions": r.purge_sessions,
                    "embargo_sessions": r.embargo_sessions,
                    "leakage_audit_passed": r.leakage_audit_passed,
                    "overall_metrics": r.overall_metrics_json,
                }
                for r in val_runs
            ],
        },
    }


def _primary_tickers(session: Session, entity_ids: set[UUID]) -> dict[UUID, str]:
    if not entity_ids:
        return {}
    rows = (
        session.execute(
            select(SecurityIdentifier)
            .where(SecurityIdentifier.entity_id.in_(entity_ids))
            .order_by(desc(SecurityIdentifier.valid_to))
        )
        .scalars()
        .all()
    )
    mapping: dict[UUID, str] = {}
    for ident in rows:
        if ident.ticker and ident.entity_id not in mapping:
            mapping[ident.entity_id] = ident.ticker
    return mapping


def build_forensics_payload(session: Session, query: ForensicQuery) -> dict[str, Any]:
    stmt = (
        select(ForensicFlag, Entity)
        .join(Entity, Entity.entity_id == ForensicFlag.entity_id)
        .order_by(desc(ForensicFlag.next_exec_session_open_utc))
    )
    if query.market != "ALL":
        stmt = stmt.where(ForensicFlag.market == query.market)
    if query.category:
        stmt = stmt.where(ForensicFlag.category == query.category)
    if query.severity:
        stmt = stmt.where(ForensicFlag.severity == query.severity)
    if query.detection_status:
        stmt = stmt.where(ForensicFlag.detection_status == query.detection_status)

    rows = session.execute(stmt).all()
    tickers = _primary_tickers(session, {e.entity_id for _, e in rows})
    search_norm = query.search.strip().lower() if query.search else None

    filtered: list[tuple[ForensicFlag, Entity, str]] = []
    by_severity: dict[str, int] = {"LOW": 0, "MEDIUM": 0, "HIGH": 0, "CRITICAL": 0}
    by_category: dict[str, int] = {}
    for flag, entity in rows:
        ticker = tickers.get(entity.entity_id, str(entity.entity_id)[:8])
        if search_norm and (
            search_norm not in ticker.lower()
            and search_norm not in entity.legal_name.lower()
            and search_norm not in flag.rule_id.lower()
            and search_norm not in flag.evidence_summary.lower()
        ):
            continue
        by_severity[flag.severity] = by_severity.get(flag.severity, 0) + 1
        by_category[flag.category] = by_category.get(flag.category, 0) + 1
        filtered.append((flag, entity, ticker))

    total = len(filtered)
    total_pages = max(1, (total + query.page_size - 1) // query.page_size)
    page = min(max(1, query.page), total_pages)
    start = (page - 1) * query.page_size
    slice_rows = filtered[start : start + query.page_size]

    rules = (
        session.execute(
            select(ForensicRuleVersion).order_by(
                ForensicRuleVersion.market.asc(),
                ForensicRuleVersion.rule_id.asc(),
            )
        )
        .scalars()
        .all()
    )
    return {
        "source": "mariadb",
        "total_flags": total,
        "page": page,
        "page_size": query.page_size,
        "total_pages": total_pages,
        "summary": {
            "by_severity": by_severity,
            "by_category": by_category,
        },
        "rules": [
            {
                "rule_id": r.rule_id,
                "rule_version": r.rule_version,
                "market": r.market,
                "category": r.category,
                "severity": r.severity,
                "description": r.description,
                "valid_from": r.valid_from.isoformat(),
                "valid_to": r.valid_to.isoformat(),
            }
            for r in rules
        ],
        "items": [
            {
                "flag_id": str(flag.flag_id),
                "entity_id": str(flag.entity_id),
                "filing_id": str(flag.filing_id) if flag.filing_id else None,
                "ticker": ticker,
                "legal_name": entity.legal_name,
                "entity_status": entity.status,
                "market": flag.market,
                "exchange": flag.exchange,
                "rule_id": flag.rule_id,
                "flag_type": flag.flag_type,
                "rule_version": flag.rule_version,
                "detector_version": flag.detector_version,
                "category": flag.category,
                "severity": flag.severity,
                "severity_level": flag.severity_level,
                "severity_score": float(flag.severity_score),
                "score": float(flag.score) if flag.score is not None else float(flag.severity_score),
                "metric_value": float(flag.metric_value) if flag.metric_value is not None else None,
                "threshold_value": float(flag.threshold_value) if flag.threshold_value is not None else None,
                "metric_unit": flag.metric_unit,
                "detection_status": flag.detection_status,
                "flag_status": flag.flag_status,
                "filed_at_utc": flag.filed_at_utc.isoformat(),
                "source_published_at": flag.source_published_at.isoformat(),
                "source_timezone": flag.source_timezone,
                "published_at_utc": flag.published_at_utc.isoformat(),
                "next_exec_session_open_utc": flag.next_exec_session_open_utc.isoformat(),
                "reporting_period_end": flag.reporting_period_end.isoformat() if flag.reporting_period_end else None,
                "source_provider": flag.source_provider,
                "source_record_id": flag.source_record_id,
                "source_ref": flag.source_ref,
                "first_detected_at": flag.first_detected_at.isoformat(),
                "last_verified_at": flag.last_verified_at.isoformat(),
                "evidence_summary": flag.evidence_summary,
                "evidence_json": flag.evidence_json,
                "raw_payload_reference": flag.raw_payload_reference,
                "payload_sha256": flag.payload_sha256,
            }
            for flag, entity, ticker in slice_rows
        ],
    }


def build_macro_exposure_payload(
    session: Session,
    query: MacroExposureQuery,
    as_of_utc: datetime | None = None,
) -> dict[str, Any]:
    factors = (
        session.execute(
            select(MacroFactorSeries).order_by(
                MacroFactorSeries.market.asc(),
                MacroFactorSeries.factor_id.asc(),
            )
        )
        .scalars()
        .all()
    )
    latest_obs_rows = session.execute(
        select(MacroFactorObservation)
        .where(MacroFactorObservation.is_missing.is_(False))
        .order_by(desc(MacroFactorObservation.observation_date))
    ).scalars().all()
    latest_by_factor: dict[str, MacroFactorObservation] = {}
    obs_count_by_factor: dict[str, int] = {}
    for obs in latest_obs_rows:
        obs_count_by_factor[obs.factor_id] = obs_count_by_factor.get(obs.factor_id, 0) + 1
        if obs.factor_id not in latest_by_factor:
            latest_by_factor[obs.factor_id] = obs

    stmt = select(MacroRollingExposure, Entity).join(Entity, Entity.entity_id == MacroRollingExposure.entity_id)
    if as_of_utc is not None:
        stmt = stmt.where(
            MacroRollingExposure.valid_from <= as_of_utc,
            MacroRollingExposure.valid_to > as_of_utc,
        )
    else:
        max_asof = session.execute(select(func.max(MacroRollingExposure.as_of_utc))).scalar_one_or_none()
        if max_asof is not None:
            stmt = stmt.where(MacroRollingExposure.as_of_utc == max_asof)
    if query.market != "ALL":
        stmt = stmt.where(Entity.primary_country == query.market)
    if query.factor_id:
        stmt = stmt.where(MacroRollingExposure.factor_id == query.factor_id)
    if query.window_sessions is not None:
        stmt = stmt.where(MacroRollingExposure.window_sessions == query.window_sessions)
    if query.significant_only:
        stmt = stmt.where(MacroRollingExposure.is_significant_5pct.is_(True))
    stmt = stmt.order_by(desc(MacroRollingExposure.r_squared), MacroRollingExposure.factor_id.asc())

    rows = session.execute(stmt).all()
    tickers = _primary_tickers(session, {e.entity_id for _, e in rows})
    search_norm = query.search.strip().lower() if query.search else None

    filtered: list[tuple[MacroRollingExposure, Entity, str]] = []
    for exp, entity in rows:
        ticker = tickers.get(entity.entity_id, str(entity.entity_id)[:8])
        if search_norm and (
            search_norm not in ticker.lower()
            and search_norm not in entity.legal_name.lower()
            and search_norm not in exp.factor_id.lower()
        ):
            continue
        filtered.append((exp, entity, ticker))

    total = len(filtered)
    total_pages = max(1, (total + query.page_size - 1) // query.page_size)
    page = min(max(1, query.page), total_pages)
    start = (page - 1) * query.page_size
    slice_rows = filtered[start : start + query.page_size]

    hyp_stmt = select(EntityMacroExposure, Entity).join(Entity, Entity.entity_id == EntityMacroExposure.entity_id)
    if as_of_utc is not None:
        hyp_stmt = hyp_stmt.where(
            EntityMacroExposure.valid_from <= as_of_utc,
            EntityMacroExposure.valid_to > as_of_utc,
        )
    if query.market != "ALL":
        hyp_stmt = hyp_stmt.where(Entity.primary_country == query.market)
    if query.factor_id:
        hyp_stmt = hyp_stmt.where(EntityMacroExposure.factor_code == query.factor_id)
    hyp_rows = session.execute(hyp_stmt.order_by(EntityMacroExposure.valid_from.desc()).limit(100)).all()
    hyp_tickers = _primary_tickers(session, {e.entity_id for _, e in hyp_rows})

    return {
        "source": "mariadb",
        "total_exposures": total,
        "page": page,
        "page_size": query.page_size,
        "total_pages": total_pages,
        "hypotheses": [
            {
                "exposure_id": str(h.exposure_id),
                "entity_id": str(h.entity_id),
                "ticker": hyp_tickers.get(e.entity_id, str(e.entity_id)[:8]),
                "legal_name": e.legal_name,
                "market": e.primary_country,
                "factor_code": h.factor_code,
                "exposure_category": h.exposure_category,
                "expected_sign": h.expected_sign,
                "revenue_share_pct": float(h.revenue_share_pct) if h.revenue_share_pct is not None else None,
                "hypothesis_status": h.hypothesis_status,
                "valid_from": h.valid_from.isoformat(),
                "valid_to": h.valid_to.isoformat(),
                "evidence_source_ref": h.evidence_source_ref,
                "evidence_published_at_utc": h.evidence_published_at_utc.isoformat(),
            }
            for h, e in hyp_rows
        ],
        "factors": [
            {
                "factor_id": f.factor_id,
                "name": f.name,
                "market": f.market,
                "frequency": f.frequency,
                "units": f.units,
                "source_provider": f.source_provider,
                "source_ticker": f.source_ticker,
                "publication_lag_days": f.publication_lag_days,
                "observations_count": obs_count_by_factor.get(f.factor_id, 0),
                "latest_observation_date": (
                    obs_rec.observation_date.isoformat()
                    if (obs_rec := latest_by_factor.get(f.factor_id)) is not None
                    else None
                ),
                "latest_value": (
                    float(obs_val)
                    if (obs_rec := latest_by_factor.get(f.factor_id)) is not None
                    and (obs_val := obs_rec.value) is not None
                    else None
                ),
            }
            for f in factors
        ],
        "items": [
            {
                "exposure_id": str(exp.exposure_id),
                "entity_id": str(exp.entity_id),
                "ticker": ticker,
                "legal_name": entity.legal_name,
                "market": entity.primary_country,
                "exchange": exp.exchange,
                "factor_id": exp.factor_id,
                "window_sessions": exp.window_sessions,
                "as_of_date": exp.as_of_date.isoformat(),
                "as_of_utc": exp.as_of_utc.isoformat(),
                "valid_from": exp.valid_from.isoformat(),
                "valid_to": exp.valid_to.isoformat(),
                "sample_size": exp.sample_size,
                "rolling_corr": exp.rolling_corr,
                "rolling_corr_60": exp.rolling_corr_60,
                "rolling_corr_252": exp.rolling_corr_252,
                "rolling_beta": exp.rolling_beta,
                "beta_std_error": exp.beta_std_error,
                "t_statistic": exp.t_statistic,
                "p_value": exp.p_value,
                "newey_west_p": exp.newey_west_p,
                "fdr_q_value": exp.fdr_q_value,
                "hypothesis_status": exp.hypothesis_status,
                "r_squared": exp.r_squared,
                "is_significant_5pct": exp.is_significant_5pct,
                "exposure_status": exp.exposure_status,
                "calculation_version": exp.calculation_version,
            }
            for exp, entity, ticker in slice_rows
        ],
    }


def build_predictive_payload(session: Session, run_id: UUID | None = None) -> dict[str, Any]:
    runs = (
        session.execute(
            select(PredictiveValidationRun).order_by(desc(PredictiveValidationRun.created_at_utc)).limit(20)
        )
        .scalars()
        .all()
    )
    selected: PredictiveValidationRun | None = None
    if run_id is not None:
        selected = next((r for r in runs if r.run_id == run_id), None)
    elif runs:
        selected = runs[0]

    folds_payload: list[dict[str, Any]] = []
    preds_payload: list[dict[str, Any]] = []
    if selected is not None:
        folds = (
            session.execute(
                select(PredictiveFoldResult)
                .where(PredictiveFoldResult.run_id == selected.run_id)
                .order_by(PredictiveFoldResult.fold_index.asc())
            )
            .scalars()
            .all()
        )
        folds_payload = [
            {
                "fold_index": f.fold_index,
                "train_start_utc": f.train_start_utc.isoformat(),
                "train_end_utc": f.train_end_utc.isoformat(),
                "purge_end_utc": f.purge_end_utc.isoformat(),
                "test_start_utc": f.test_start_utc.isoformat(),
                "test_end_utc": f.test_end_utc.isoformat(),
                "n_train_raw": f.n_train_raw,
                "n_purged": f.n_purged,
                "n_train_effective": f.n_train_effective,
                "n_test": f.n_test,
                "metrics": f.metrics_json,
                "coefficients": f.coefficients_json,
            }
            for f in folds
        ]
        pred_rows = session.execute(
            select(PredictivePrediction, Entity)
            .join(Entity, Entity.entity_id == PredictivePrediction.entity_id)
            .where(PredictivePrediction.run_id == selected.run_id)
            .order_by(desc(PredictivePrediction.event_anchor_utc))
            .limit(40)
        ).all()
        tickers = _primary_tickers(session, {e.entity_id for _, e in pred_rows})
        preds_payload = [
            {
                "pred_id": str(p.pred_id),
                "fold_index": p.fold_index,
                "event_id": str(p.event_id),
                "ticker": tickers.get(e.entity_id, str(e.entity_id)[:8]),
                "market": p.market,
                "event_anchor_utc": p.event_anchor_utc.isoformat(),
                "features_as_of_utc": p.features_as_of_utc.isoformat(),
                "horizon_days": p.horizon_days,
                "y_true": p.y_true,
                "y_pred": p.y_pred,
                "y_prob": p.y_prob,
            }
            for p, e in pred_rows
        ]

    step3_runs = (
        session.execute(
            select(ValidationExperimentRun).order_by(desc(ValidationExperimentRun.created_at_utc)).limit(20)
        )
        .scalars()
        .all()
    )

    return {
        "source": "mariadb",
        "step3_experiments": [
            {
                "run_id": str(r.run_id),
                "experiment_code": r.experiment_code,
                "model_type": r.model_type,
                "target_name": r.target_name,
                "horizon_days": r.horizon_days,
                "embargo_sessions": r.embargo_sessions,
                "aggregate_metrics": r.aggregate_metrics_json,
                "baseline_comparison": r.baseline_comparison_json,
                "leakage_audit_passed": r.leakage_audit_passed,
                "created_at_utc": r.created_at_utc.isoformat(),
            }
            for r in step3_runs
        ],
        "runs": [
            {
                "run_id": str(r.run_id),
                "run_name": r.run_name,
                "target_name": r.target_name,
                "horizon_days": r.horizon_days,
                "model_family": r.model_family,
                "purge_sessions": r.purge_sessions,
                "embargo_sessions": r.embargo_sessions,
                "min_train_events": r.min_train_events,
                "leakage_audit_passed": r.leakage_audit_passed,
                "overall_metrics": r.overall_metrics_json,
                "status": r.status,
                "created_at_utc": r.created_at_utc.isoformat(),
            }
            for r in runs
        ],
        "selected_run": (
            {
                "run_id": str(selected.run_id),
                "run_name": selected.run_name,
                "target_name": selected.target_name,
                "horizon_days": selected.horizon_days,
                "model_family": selected.model_family,
                "purge_sessions": selected.purge_sessions,
                "embargo_sessions": selected.embargo_sessions,
                "overall_metrics": selected.overall_metrics_json,
                "leakage_audit_passed": selected.leakage_audit_passed,
                "leakage_audit": selected.leakage_audit_json,
                "folds": folds_payload,
                "sample_predictions": preds_payload,
            }
            if selected is not None
            else None
        ),
    }
