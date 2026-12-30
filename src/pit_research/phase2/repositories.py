from collections.abc import Sequence
from datetime import datetime
from uuid import UUID, uuid4

from sqlalchemy import and_, select
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.orm import Session

from pit_research.db.models import (
    ForensicFlag,
    ForensicRuleVersion,
    MacroFactorObservation,
    MacroFactorSeries,
    MacroRollingExposure,
    PredictiveFoldResult,
    PredictivePrediction,
    PredictiveValidationRun,
)
from pit_research.db.temporal import ensure_utc
from pit_research.phase2.contracts import (
    FoldResult,
    ForensicFlagCandidate,
    ForensicRuleSpec,
    LeakageAuditReport,
    MacroExposureRecord,
    MacroFactorDefinition,
    MacroObservationCandidate,
    PredictionRecord,
    ValidationConfig,
)


def upsert_forensic_rule_versions(session: Session, rules: Sequence[ForensicRuleSpec]) -> int:
    for rule in rules:
        existing = session.execute(
            select(ForensicRuleVersion).where(
                and_(
                    ForensicRuleVersion.rule_id == rule.rule_id,
                    ForensicRuleVersion.rule_version == rule.rule_version,
                )
            )
        ).scalar_one_or_none()
        if existing is not None:
            existing.market = rule.market
            existing.category = rule.category
            existing.severity = rule.severity
            existing.description = rule.description
            existing.parameters_json = rule.parameters
            existing.valid_from = rule.valid_from
            existing.valid_to = rule.valid_to
            existing.is_active = True
        else:
            session.add(
                ForensicRuleVersion(
                    rule_uid=uuid4(),
                    rule_id=rule.rule_id,
                    rule_version=rule.rule_version,
                    market=rule.market,
                    category=rule.category,
                    severity=rule.severity,
                    description=rule.description,
                    parameters_json=rule.parameters,
                    valid_from=rule.valid_from,
                    valid_to=rule.valid_to,
                    is_active=True,
                )
            )
    session.flush()
    return len(rules)


def upsert_forensic_flags(session: Session, flags: Sequence[ForensicFlagCandidate]) -> int:
    for flag in flags:
        stmt = mysql_insert(ForensicFlag).values(
            flag_id=uuid4(),
            entity_id=flag.entity_id,
            filing_id=flag.filing_id,
            market=flag.market,
            exchange=flag.exchange,
            rule_id=flag.rule_id,
            rule_version=flag.rule_version,
            category=flag.category,
            severity=flag.severity,
            score=flag.score,
            source_published_at=flag.source_published_at,
            source_timezone=flag.source_timezone,
            published_at_utc=flag.published_at_utc,
            next_exec_session_open_utc=flag.next_exec_session_open_utc,
            reporting_period_end=flag.reporting_period_end,
            source_provider=flag.source_provider,
            source_record_id=flag.source_record_id,
            evidence_summary=flag.evidence_summary,
            evidence_json=flag.evidence_json,
            raw_payload_reference=flag.raw_payload_reference,
            payload_sha256=flag.payload_sha256,
            retrieved_at_utc=flag.retrieved_at_utc,
            detection_status=flag.detection_status,
        )
        upsert_stmt = stmt.on_duplicate_key_update(
            filing_id=stmt.inserted.filing_id,
            severity=stmt.inserted.severity,
            score=stmt.inserted.score,
            evidence_summary=stmt.inserted.evidence_summary,
            evidence_json=stmt.inserted.evidence_json,
            raw_payload_reference=stmt.inserted.raw_payload_reference,
            payload_sha256=stmt.inserted.payload_sha256,
            retrieved_at_utc=stmt.inserted.retrieved_at_utc,
            detection_status=stmt.inserted.detection_status,
        )
        session.execute(upsert_stmt)
    return len(flags)


def upsert_macro_series(session: Session, definitions: Sequence[MacroFactorDefinition]) -> int:
    for factor in definitions:
        stmt = mysql_insert(MacroFactorSeries).values(
            factor_id=factor.factor_id,
            name=factor.name,
            market=factor.market,
            frequency=factor.frequency,
            units=factor.units,
            source_provider=factor.source_provider,
            source_ticker=factor.source_ticker,
            publication_lag_days=factor.publication_lag_days,
        )
        upsert_stmt = stmt.on_duplicate_key_update(
            name=stmt.inserted.name,
            market=stmt.inserted.market,
            frequency=stmt.inserted.frequency,
            units=stmt.inserted.units,
            source_provider=stmt.inserted.source_provider,
            source_ticker=stmt.inserted.source_ticker,
            publication_lag_days=stmt.inserted.publication_lag_days,
        )
        session.execute(upsert_stmt)
    return len(definitions)


def upsert_macro_observations(session: Session, rows: Sequence[MacroObservationCandidate]) -> int:
    for obs in rows:
        obs_uuid = uuid4()
        dq_st = "MISSING" if obs.is_missing else "VERIFIED"
        stmt = mysql_insert(MacroFactorObservation).values(
            obs_id=obs_uuid,
            observation_id=obs_uuid,
            factor_id=obs.factor_id,
            factor_code=obs.factor_id,
            observation_date=obs.observation_date,
            value=obs.value,
            observation_value=obs.value,
            return_1d=obs.return_1d,
            source_published_at=obs.source_published_at,
            source_timezone=obs.source_timezone,
            published_at_utc=obs.published_at_utc,
            source_published_at_utc=obs.published_at_utc,
            retrieved_at_utc=obs.retrieved_at_utc,
            source_record_id=f"{obs.factor_id}:{obs.observation_date.isoformat()}:r1",
            revision_number=1,
            source_provider=obs.processing_version,
            data_quality_status=dq_st,
            raw_payload_reference=obs.raw_payload_reference,
            payload_sha256=obs.payload_sha256,
            is_missing=obs.is_missing,
            processing_version=obs.processing_version,
        )
        upsert_stmt = stmt.on_duplicate_key_update(
            value=stmt.inserted.value,
            observation_value=stmt.inserted.observation_value,
            return_1d=stmt.inserted.return_1d,
            source_published_at=stmt.inserted.source_published_at,
            published_at_utc=stmt.inserted.published_at_utc,
            source_published_at_utc=stmt.inserted.source_published_at_utc,
            retrieved_at_utc=stmt.inserted.retrieved_at_utc,
            data_quality_status=stmt.inserted.data_quality_status,
            raw_payload_reference=stmt.inserted.raw_payload_reference,
            payload_sha256=stmt.inserted.payload_sha256,
            is_missing=stmt.inserted.is_missing,
        )
        session.execute(upsert_stmt)
    return len(rows)


def upsert_entity_macro_exposures(session: Session, records: Sequence[MacroExposureRecord]) -> int:
    for rec in records:
        existing = session.execute(
            select(MacroRollingExposure).where(
                and_(
                    MacroRollingExposure.entity_id == rec.entity_id,
                    MacroRollingExposure.factor_id == rec.factor_id,
                    MacroRollingExposure.window_sessions == rec.window_sessions,
                    MacroRollingExposure.calculation_version == rec.calculation_version,
                    MacroRollingExposure.valid_from == rec.valid_from,
                )
            )
        ).scalar_one_or_none()
        if existing is not None:
            existing.valid_to = rec.valid_to
            existing.as_of_date = rec.as_of_date
            existing.as_of_utc = rec.as_of_utc
            existing.sample_size = rec.sample_size
            existing.rolling_corr = rec.rolling_corr
            existing.rolling_beta = rec.rolling_beta
            existing.beta_std_error = rec.beta_std_error
            existing.t_statistic = rec.t_statistic
            existing.p_value = rec.p_value
            existing.r_squared = rec.r_squared
            existing.is_significant_5pct = rec.is_significant_5pct
            existing.exposure_status = rec.exposure_status
            existing.computed_at_utc = rec.computed_at_utc
            existing.lineage_json = rec.lineage_json
        else:
            session.add(
                MacroRollingExposure(
                    exposure_id=uuid4(),
                    entity_id=rec.entity_id,
                    factor_id=rec.factor_id,
                    exchange=rec.exchange,
                    window_sessions=rec.window_sessions,
                    as_of_date=rec.as_of_date,
                    as_of_utc=rec.as_of_utc,
                    valid_from=rec.valid_from,
                    valid_to=rec.valid_to,
                    sample_size=rec.sample_size,
                    rolling_corr=rec.rolling_corr,
                    rolling_beta=rec.rolling_beta,
                    beta_std_error=rec.beta_std_error,
                    t_statistic=rec.t_statistic,
                    p_value=rec.p_value,
                    r_squared=rec.r_squared,
                    is_significant_5pct=rec.is_significant_5pct,
                    exposure_status=rec.exposure_status,
                    calculation_version=rec.calculation_version,
                    computed_at_utc=rec.computed_at_utc,
                    lineage_json=rec.lineage_json,
                )
            )
    return len(records)


def persist_walk_forward_run(
    session: Session,
    run_id: UUID,
    config: ValidationConfig,
    folds: Sequence[FoldResult],
    predictions: Sequence[PredictionRecord],
    overall_metrics: dict[str, float | None],
    leakage_audit: LeakageAuditReport,
) -> UUID:
    session.add(
        PredictiveValidationRun(
            run_id=run_id,
            run_name=config.run_name,
            target_name=config.target_name,
            horizon_days=config.horizon_days,
            model_family=config.model_family,
            purge_sessions=config.purge_sessions,
            embargo_sessions=config.embargo_sessions,
            min_train_events=config.min_train_events,
            feature_spec_version=config.feature_spec_version,
            calculation_version=config.calculation_version,
            overall_metrics_json=overall_metrics,
            leakage_audit_passed=leakage_audit.passed,
            leakage_audit_json=leakage_audit.model_dump(mode="json"),
            status="COMPLETED" if leakage_audit.passed else "LEAKAGE_FAILED",
        )
    )
    session.flush()
    for fold in folds:
        session.add(
            PredictiveFoldResult(
                fold_id=uuid4(),
                run_id=run_id,
                fold_index=fold.fold_index,
                train_start_utc=fold.train_start_utc,
                train_end_utc=fold.train_end_utc,
                purge_end_utc=fold.purge_end_utc,
                test_start_utc=fold.test_start_utc,
                test_end_utc=fold.test_end_utc,
                n_train_raw=fold.n_train_raw,
                n_purged=fold.n_purged,
                n_train_effective=fold.n_train_effective,
                n_test=fold.n_test,
                metrics_json=fold.metrics,
                coefficients_json=fold.coefficients,
            )
        )
    for pred in predictions:
        session.add(
            PredictivePrediction(
                pred_id=uuid4(),
                run_id=run_id,
                fold_index=pred.fold_index,
                event_id=pred.event_id,
                entity_id=pred.entity_id,
                market=pred.market,
                event_anchor_utc=pred.event_anchor_utc,
                horizon_days=pred.horizon_days,
                y_true=pred.y_true,
                y_pred=pred.y_pred,
                y_prob=pred.y_prob,
                features_as_of_utc=pred.features_as_of_utc,
                features_json=pred.features,
            )
        )
    return run_id


def query_forensic_flags_as_of(
    session: Session,
    entity_id: UUID,
    as_of_utc: datetime,
) -> list[ForensicFlag]:
    ts = ensure_utc(as_of_utc)
    return list(
        session.execute(
            select(ForensicFlag)
            .where(
                and_(
                    ForensicFlag.entity_id == entity_id,
                    ForensicFlag.next_exec_session_open_utc <= ts,
                )
            )
            .order_by(ForensicFlag.next_exec_session_open_utc.asc())
        )
        .scalars()
        .all()
    )


def query_macro_exposure_as_of(
    session: Session,
    entity_id: UUID,
    as_of_utc: datetime,
) -> list[MacroRollingExposure]:
    ts = ensure_utc(as_of_utc)
    return list(
        session.execute(
            select(MacroRollingExposure)
            .where(
                and_(
                    MacroRollingExposure.entity_id == entity_id,
                    MacroRollingExposure.valid_from <= ts,
                    MacroRollingExposure.valid_to > ts,
                )
            )
            .order_by(MacroRollingExposure.factor_id.asc(), MacroRollingExposure.window_sessions.asc())
        )
        .scalars()
        .all()
    )
