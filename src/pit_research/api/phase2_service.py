from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from sqlalchemy import and_, desc, func, select
from sqlalchemy.orm import Session

from pit_research.db.models import (
    CorporateAction,
    Entity,
    EntityMacroExposure,
    EntityMetadataHistory,
    EventStudyResultRecord,
    Filing,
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
    ValidationFoldResult,
)
from pit_research.db.temporal import ensure_utc, is_valid_at


@dataclass(frozen=True, slots=True)
class ForensicQuery:
    market: Literal["ALL", "US", "IN"] = "ALL"
    category: str | None = None
    severity: str | None = None
    detection_status: str | None = None
    entity_id: UUID | None = None
    flag_type: str | None = None
    search: str | None = None
    page: int = 1
    page_size: int = 25


@dataclass(frozen=True, slots=True)
class MacroExposureQuery:
    market: Literal["ALL", "US", "IN"] = "ALL"
    factor_id: str | None = None
    entity_id: UUID | None = None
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


def _historical_tickers_map(
    session: Session,
    entity_ids: set[UUID],
) -> tuple[dict[UUID, str], dict[UUID, list[SecurityIdentifier]]]:
    if not entity_ids:
        return {}, {}
    rows = (
        session.execute(
            select(SecurityIdentifier)
            .where(SecurityIdentifier.entity_id.in_(entity_ids))
            .order_by(desc(SecurityIdentifier.valid_to))
        )
        .scalars()
        .all()
    )
    primary: dict[UUID, str] = {}
    by_ent: dict[UUID, list[SecurityIdentifier]] = {}
    for ident in rows:
        by_ent.setdefault(ident.entity_id, []).append(ident)
        if ident.ticker and ident.entity_id not in primary:
            primary[ident.entity_id] = ident.ticker
    return primary, by_ent


def _resolve_ticker_at(
    by_ent: dict[UUID, list[SecurityIdentifier]],
    entity_id: UUID,
    at_utc: datetime,
    fallback: str,
) -> str:
    ts = ensure_utc(at_utc)
    for ident in by_ent.get(entity_id, ()):
        if ident.ticker and is_valid_at(ensure_utc(ident.valid_from), ident.valid_to, ts):
            return ident.ticker
    return fallback


def _classify_signal_bucket(flag: ForensicFlag) -> str:
    token = f"{flag.rule_id} {flag.flag_type} {flag.category}".upper()
    if "AUDITOR" in token:
        return "auditor_resignation"
    if "RESTATEMENT" in token or "4.02" in token:
        return "accounting_restatement"
    if "FORM4" in token:
        return "form4_cluster_selling"
    if "RPT" in token:
        return "rpt_anomalies"
    if "PLEDGE" in token:
        return "promoter_pledge_changes"
    if "SEBI" in token:
        return "sebi_enforcement"
    if "SBC" in token:
        return "sbc_dilution"
    return "other_governance"


def _serialize_forensic_flag(
    flag: ForensicFlag,
    entity: Entity,
    historical_ticker: str,
    filing: Filing | None,
) -> dict[str, Any]:
    return {
        "flag_id": str(flag.flag_id),
        "entity_id": str(flag.entity_id),
        "filing_id": str(flag.filing_id) if flag.filing_id else None,
        "ticker": historical_ticker,
        "historical_ticker": historical_ticker,
        "legal_name": entity.legal_name,
        "entity_status": entity.status,
        "market": flag.market,
        "exchange": flag.exchange,
        "rule_id": flag.rule_id,
        "flag_type": flag.flag_type,
        "signal_bucket": _classify_signal_bucket(flag),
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
        "source_url": filing.source_url if filing is not None else None,
        "filing_headline": filing.headline if filing is not None else None,
        "first_detected_at": flag.first_detected_at.isoformat(),
        "last_verified_at": flag.last_verified_at.isoformat(),
        "evidence_summary": flag.evidence_summary,
        "evidence_json": flag.evidence_json,
        "raw_payload_reference": flag.raw_payload_reference,
        "payload_sha256": flag.payload_sha256,
        "disclaimer": (
            "Deterministic governance/disclosure indicator derived from public filings; "
            "not a confirmed legal or accounting finding of wrongdoing."
        ),
    }


def get_forensic_flag_detail(session: Session, flag_id: UUID) -> dict[str, Any] | None:
    row = session.execute(
        select(ForensicFlag, Entity, Filing)
        .join(Entity, Entity.entity_id == ForensicFlag.entity_id)
        .outerjoin(Filing, Filing.filing_id == ForensicFlag.filing_id)
        .where(ForensicFlag.flag_id == flag_id)
    ).one_or_none()
    if row is None:
        return None
    flag, entity, filing = row
    primary, by_ent = _historical_tickers_map(session, {entity.entity_id})
    fallback = primary.get(entity.entity_id, str(entity.entity_id)[:8])
    hist_ticker = _resolve_ticker_at(by_ent, entity.entity_id, flag.published_at_utc, fallback)
    return _serialize_forensic_flag(flag, entity, hist_ticker, filing)


def build_forensics_payload(session: Session, query: ForensicQuery) -> dict[str, Any]:
    stmt = (
        select(ForensicFlag, Entity, Filing)
        .join(Entity, Entity.entity_id == ForensicFlag.entity_id)
        .outerjoin(Filing, Filing.filing_id == ForensicFlag.filing_id)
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
    if query.entity_id is not None:
        stmt = stmt.where(ForensicFlag.entity_id == query.entity_id)
    if query.flag_type:
        stmt = stmt.where(ForensicFlag.flag_type == query.flag_type)

    rows = session.execute(stmt).all()
    primary_tickers, by_ent_idents = _historical_tickers_map(session, {e.entity_id for _, e, _ in rows})
    search_norm = query.search.strip().lower() if query.search else None

    filtered: list[tuple[ForensicFlag, Entity, Filing | None, str]] = []
    by_severity: dict[str, int] = {"LOW": 0, "MEDIUM": 0, "HIGH": 0, "CRITICAL": 0}
    by_category: dict[str, int] = {}
    by_flag_type: dict[str, int] = {}
    by_market: dict[str, dict[str, int]] = {
        "US": {"total": 0, "CRITICAL": 0, "HIGH": 0, "MEDIUM": 0, "LOW": 0},
        "IN": {"total": 0, "CRITICAL": 0, "HIGH": 0, "MEDIUM": 0, "LOW": 0},
    }
    signal_buckets: dict[str, int] = {
        "auditor_resignation": 0,
        "accounting_restatement": 0,
        "form4_cluster_selling": 0,
        "rpt_anomalies": 0,
        "promoter_pledge_changes": 0,
        "sebi_enforcement": 0,
        "sbc_dilution": 0,
        "other_governance": 0,
    }
    entities_seen: dict[UUID, dict[str, str]] = {}

    for flag, entity, filing in rows:
        fallback_tkr = primary_tickers.get(entity.entity_id, str(entity.entity_id)[:8])
        hist_ticker = _resolve_ticker_at(by_ent_idents, entity.entity_id, flag.published_at_utc, fallback_tkr)
        if search_norm and (
            search_norm not in hist_ticker.lower()
            and search_norm not in entity.legal_name.lower()
            and search_norm not in flag.rule_id.lower()
            and search_norm not in flag.flag_type.lower()
            and search_norm not in flag.evidence_summary.lower()
        ):
            continue
        by_severity[flag.severity] = by_severity.get(flag.severity, 0) + 1
        by_category[flag.category] = by_category.get(flag.category, 0) + 1
        by_flag_type[flag.flag_type] = by_flag_type.get(flag.flag_type, 0) + 1
        mkt_box = by_market.setdefault(flag.market, {"total": 0, "CRITICAL": 0, "HIGH": 0, "MEDIUM": 0, "LOW": 0})
        mkt_box["total"] += 1
        mkt_box[flag.severity] = mkt_box.get(flag.severity, 0) + 1
        bucket = _classify_signal_bucket(flag)
        signal_buckets[bucket] = signal_buckets.get(bucket, 0) + 1
        if entity.entity_id not in entities_seen:
            entities_seen[entity.entity_id] = {
                "entity_id": str(entity.entity_id),
                "ticker": fallback_tkr,
                "legal_name": entity.legal_name,
                "market": entity.primary_country,
            }
        filtered.append((flag, entity, filing, hist_ticker))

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
        "disclaimer": (
            "Deterministic governance indicators derived from official disclosures; "
            "flags indicate risk signals, not confirmed legal or accounting findings."
        ),
        "total_flags": total,
        "page": page,
        "page_size": query.page_size,
        "total_pages": total_pages,
        "summary": {
            "by_severity": by_severity,
            "by_category": by_category,
            "by_flag_type": by_flag_type,
            "by_market": by_market,
            "signal_buckets": signal_buckets,
        },
        "entities": sorted(entities_seen.values(), key=lambda x: x["ticker"]),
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
            _serialize_forensic_flag(flag, entity, hist_ticker, filing)
            for flag, entity, filing, hist_ticker in slice_rows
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

    asof_dates_rows = (
        session.execute(
            select(MacroRollingExposure.as_of_utc)
            .distinct()
            .order_by(desc(MacroRollingExposure.as_of_utc))
            .limit(60)
        )
        .scalars()
        .all()
    )
    available_as_of_dates = [ensure_utc(d).isoformat() for d in asof_dates_rows]

    stmt = select(MacroRollingExposure, Entity).join(Entity, Entity.entity_id == MacroRollingExposure.entity_id)
    if as_of_utc is not None:
        cutoff = ensure_utc(as_of_utc)
        stmt = stmt.where(
            MacroRollingExposure.valid_from <= cutoff,
            MacroRollingExposure.valid_to > cutoff,
            MacroRollingExposure.as_of_utc <= cutoff,
        )
    else:
        max_asof = session.execute(select(func.max(MacroRollingExposure.as_of_utc))).scalar_one_or_none()
        if max_asof is not None:
            stmt = stmt.where(MacroRollingExposure.as_of_utc == max_asof)
    if query.market != "ALL":
        stmt = stmt.where(Entity.primary_country == query.market)
    if query.factor_id:
        stmt = stmt.where(MacroRollingExposure.factor_id == query.factor_id)
    if query.entity_id is not None:
        stmt = stmt.where(MacroRollingExposure.entity_id == query.entity_id)
    if query.window_sessions is not None:
        stmt = stmt.where(MacroRollingExposure.window_sessions == query.window_sessions)
    if query.significant_only:
        stmt = stmt.where(MacroRollingExposure.is_significant_5pct.is_(True))
    stmt = stmt.order_by(desc(MacroRollingExposure.r_squared), MacroRollingExposure.factor_id.asc())

    rows = session.execute(stmt).all()
    all_ent_rows = session.execute(select(Entity).order_by(Entity.legal_name.asc())).scalars().all()
    tickers = _primary_tickers(session, {e.entity_id for e in all_ent_rows} | {e.entity_id for _, e in rows})
    search_norm = query.search.strip().lower() if query.search else None

    hyp_stmt = select(EntityMacroExposure, Entity).join(Entity, Entity.entity_id == EntityMacroExposure.entity_id)
    if as_of_utc is not None:
        cutoff_h = ensure_utc(as_of_utc)
        hyp_stmt = hyp_stmt.where(
            EntityMacroExposure.valid_from <= cutoff_h,
            EntityMacroExposure.valid_to > cutoff_h,
            EntityMacroExposure.evidence_published_at_utc <= cutoff_h,
        )
    if query.market != "ALL":
        hyp_stmt = hyp_stmt.where(Entity.primary_country == query.market)
    if query.factor_id:
        hyp_stmt = hyp_stmt.where(EntityMacroExposure.factor_code == query.factor_id)
    if query.entity_id is not None:
        hyp_stmt = hyp_stmt.where(EntityMacroExposure.entity_id == query.entity_id)
    hyp_rows = session.execute(hyp_stmt.order_by(EntityMacroExposure.valid_from.desc()).limit(150)).all()

    hyp_lookup: dict[tuple[UUID, str], EntityMacroExposure] = {}
    for h, _ in hyp_rows:
        key = (h.entity_id, h.factor_code)
        if key not in hyp_lookup:
            hyp_lookup[key] = h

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

    matrix_factors = sorted({exp.factor_id for exp, _, _ in filtered})[:8]
    matrix_entities_seen: list[dict[str, str]] = []
    matrix_cells: list[dict[str, Any]] = []
    seen_m_eids: set[UUID] = set()
    for _exp, ent, tkr in filtered:
        if ent.entity_id not in seen_m_eids and len(seen_m_eids) < 12:
            seen_m_eids.add(ent.entity_id)
            matrix_entities_seen.append({"entity_id": str(ent.entity_id), "ticker": tkr, "market": ent.primary_country})
    for exp, ent, tkr in filtered:
        if ent.entity_id in seen_m_eids and exp.factor_id in matrix_factors:
            corr_val = exp.rolling_corr_252 if exp.rolling_corr_252 is not None else exp.rolling_corr
            matrix_cells.append(
                {
                    "entity_id": str(ent.entity_id),
                    "ticker": tkr,
                    "factor_id": exp.factor_id,
                    "corr": corr_val,
                    "corr_60": exp.rolling_corr_60,
                    "corr_252": exp.rolling_corr_252,
                    "beta": exp.rolling_beta,
                    "p_value": exp.newey_west_p if exp.newey_west_p is not None else exp.p_value,
                    "sample_size": exp.sample_size,
                    "hypothesis_status": exp.hypothesis_status or exp.exposure_status,
                }
            )

    history_rows: list[dict[str, Any]] = []
    if query.entity_id is not None:
        hist_q = (
            select(MacroRollingExposure)
            .where(MacroRollingExposure.entity_id == query.entity_id)
            .order_by(desc(MacroRollingExposure.valid_from))
            .limit(80)
        )
        if as_of_utc is not None:
            hist_q = hist_q.where(MacroRollingExposure.as_of_utc <= ensure_utc(as_of_utc))
        for hr in session.execute(hist_q).scalars().all():
            history_rows.append(
                {
                    "exposure_id": str(hr.exposure_id),
                    "factor_id": hr.factor_id,
                    "window_sessions": hr.window_sessions,
                    "as_of_utc": hr.as_of_utc.isoformat(),
                    "valid_from": hr.valid_from.isoformat(),
                    "valid_to": hr.valid_to.isoformat(),
                    "sample_size": hr.sample_size,
                    "rolling_corr_60": hr.rolling_corr_60,
                    "rolling_corr_252": hr.rolling_corr_252,
                    "rolling_corr": hr.rolling_corr,
                    "rolling_beta": hr.rolling_beta,
                    "p_value": hr.newey_west_p if hr.newey_west_p is not None else hr.p_value,
                    "hypothesis_status": hr.hypothesis_status or hr.exposure_status,
                    "calculation_version": hr.calculation_version,
                }
            )

    return {
        "source": "mariadb",
        "disclaimer": (
            "Empirical rolling correlations and regression betas measure statistical co-movement at historical "
            "cutoffs; correlation does not imply causation."
        ),
        "as_of_utc": as_of_utc.isoformat() if as_of_utc is not None else None,
        "available_as_of_dates": available_as_of_dates,
        "entities": [
            {
                "entity_id": str(e.entity_id),
                "ticker": tickers.get(e.entity_id, str(e.entity_id)[:8]),
                "legal_name": e.legal_name,
                "market": e.primary_country,
            }
            for e in all_ent_rows
        ],
        "correlation_matrix": {
            "entities": matrix_entities_seen,
            "factors": matrix_factors,
            "cells": matrix_cells,
        },
        "history": history_rows,
        "total_exposures": total,
        "page": page,
        "page_size": query.page_size,
        "total_pages": total_pages,
        "hypotheses": [
            {
                "exposure_id": str(h.exposure_id),
                "entity_id": str(h.entity_id),
                "ticker": tickers.get(e.entity_id, str(e.entity_id)[:8]),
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
                "expected_sign": (
                    hyp_match.expected_sign
                    if (hyp_match := hyp_lookup.get((exp.entity_id, exp.factor_code or exp.factor_id))) is not None
                    else None
                ),
                "revenue_share_pct": (
                    float(hyp_match.revenue_share_pct)
                    if (hyp_match := hyp_lookup.get((exp.entity_id, exp.factor_code or exp.factor_id))) is not None
                    and hyp_match.revenue_share_pct is not None
                    else None
                ),
                "rolling_corr": exp.rolling_corr,
                "rolling_corr_60": exp.rolling_corr_60,
                "rolling_corr_252": exp.rolling_corr_252,
                "rolling_beta": exp.rolling_beta,
                "beta_std_error": exp.beta_std_error,
                "t_statistic": exp.t_statistic,
                "p_value": exp.p_value,
                "newey_west_p": exp.newey_west_p,
                "fdr_q_value": exp.fdr_q_value,
                "hypothesis_status": exp.hypothesis_status or exp.exposure_status,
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
    step3_run_ids = [r.run_id for r in step3_runs]
    step3_folds_by_run: dict[UUID, list[ValidationFoldResult]] = {}
    if step3_run_ids:
        all_s3_folds = (
            session.execute(
                select(ValidationFoldResult)
                .where(ValidationFoldResult.run_id.in_(step3_run_ids))
                .order_by(ValidationFoldResult.fold_index.asc())
            )
            .scalars()
            .all()
        )
        for sf in all_s3_folds:
            step3_folds_by_run.setdefault(sf.run_id, []).append(sf)

    return {
        "source": "mariadb",
        "disclaimer": (
            "Walk-forward results represent historical purged out-of-sample backtests, "
            "not guaranteed investment predictions."
        ),
        "step3_experiments": [
            {
                "run_id": str(r.run_id),
                "experiment_code": r.experiment_code,
                "model_type": r.model_type,
                "target_name": r.target_name,
                "horizon_days": r.horizon_days,
                "embargo_sessions": r.embargo_sessions,
                "feature_names": r.feature_names_json,
                "feature_registry": r.feature_registry_json,
                "aggregate_metrics": r.aggregate_metrics_json,
                "baseline_comparison": r.baseline_comparison_json,
                "leakage_audit_passed": r.leakage_audit_passed,
                "leakage_audit": r.leakage_audit_json,
                "created_at_utc": r.created_at_utc.isoformat(),
                "folds": [
                    {
                        "fold_index": sf.fold_index,
                        "train_start_utc": sf.train_start_utc.isoformat(),
                        "train_end_utc": sf.train_end_utc.isoformat(),
                        "purge_cutoff_utc": sf.purge_cutoff_utc.isoformat(),
                        "embargo_end_utc": sf.embargo_end_utc.isoformat(),
                        "test_start_utc": sf.test_start_utc.isoformat(),
                        "test_end_utc": sf.test_end_utc.isoformat(),
                        "n_train_raw": sf.n_train_raw,
                        "n_purged": sf.n_purged,
                        "n_embargoed": sf.n_embargoed,
                        "n_train_effective": sf.n_train_effective,
                        "n_test": sf.n_test,
                        "n_positive": sf.n_positive,
                        "n_negative": sf.n_negative,
                        "selected_alpha": sf.selected_alpha,
                        "metrics": sf.metrics_json,
                    }
                    for sf in step3_folds_by_run.get(r.run_id, ())
                ],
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


def list_research_entities_payload(
    session: Session,
    *,
    market: Literal["ALL", "US", "IN"] = "ALL",
    search: str | None = None,
) -> dict[str, Any]:
    stmt = select(Entity).order_by(Entity.legal_name.asc())
    if market != "ALL":
        stmt = stmt.where(Entity.primary_country == market)
    entities = session.execute(stmt).scalars().all()
    tickers = _primary_tickers(session, {e.entity_id for e in entities})

    flag_counts = dict(
        session.execute(
            select(ForensicFlag.entity_id, func.count(ForensicFlag.flag_id)).group_by(ForensicFlag.entity_id)
        ).all()
    )
    event_counts = dict(
        session.execute(
            select(
                EventStudyResultRecord.entity_id,
                func.count(func.distinct(EventStudyResultRecord.event_id)),
            ).group_by(EventStudyResultRecord.entity_id)
        ).all()
    )
    exp_counts = dict(
        session.execute(
            select(EntityMacroExposure.entity_id, func.count(EntityMacroExposure.exposure_id)).group_by(
                EntityMacroExposure.entity_id
            )
        ).all()
    )

    q_norm = search.strip().lower() if search else None
    items: list[dict[str, Any]] = []
    for ent in entities:
        tkr = tickers.get(ent.entity_id, str(ent.entity_id)[:8])
        if q_norm and q_norm not in tkr.lower() and q_norm not in ent.legal_name.lower():
            continue
        items.append(
            {
                "entity_id": str(ent.entity_id),
                "ticker": tkr,
                "legal_name": ent.legal_name,
                "market": ent.primary_country,
                "sector": ent.sector,
                "status": ent.status,
                "flag_count": int(flag_counts.get(ent.entity_id, 0)),
                "event_count": int(event_counts.get(ent.entity_id, 0)),
                "hypothesis_count": int(exp_counts.get(ent.entity_id, 0)),
            }
        )
    return {"source": "mariadb", "total": len(items), "items": items}


def build_entity_research_profile(session: Session, entity_id: UUID) -> dict[str, Any] | None:
    ent = session.get(Entity, entity_id)
    if ent is None:
        return None

    idents = (
        session.execute(
            select(SecurityIdentifier)
            .where(SecurityIdentifier.entity_id == entity_id)
            .order_by(SecurityIdentifier.valid_from.asc())
        )
        .scalars()
        .all()
    )
    meta_rows = (
        session.execute(
            select(EntityMetadataHistory)
            .where(EntityMetadataHistory.entity_id == entity_id)
            .order_by(EntityMetadataHistory.valid_from.asc())
        )
        .scalars()
        .all()
    )
    ca_rows = (
        session.execute(
            select(CorporateAction)
            .where(CorporateAction.entity_id == entity_id)
            .order_by(desc(CorporateAction.ex_date))
        )
        .scalars()
        .all()
    )
    filings = (
        session.execute(
            select(Filing).where(Filing.entity_id == entity_id).order_by(desc(Filing.published_at_utc)).limit(80)
        )
        .scalars()
        .all()
    )
    flags = (
        session.execute(
            select(ForensicFlag)
            .where(ForensicFlag.entity_id == entity_id)
            .order_by(desc(ForensicFlag.next_exec_session_open_utc))
        )
        .scalars()
        .all()
    )
    hyps = (
        session.execute(
            select(EntityMacroExposure)
            .where(EntityMacroExposure.entity_id == entity_id)
            .order_by(desc(EntityMacroExposure.valid_from))
        )
        .scalars()
        .all()
    )
    rolls = (
        session.execute(
            select(MacroRollingExposure)
            .where(MacroRollingExposure.entity_id == entity_id)
            .order_by(desc(MacroRollingExposure.as_of_utc), MacroRollingExposure.factor_id.asc())
            .limit(120)
        )
        .scalars()
        .all()
    )
    es_t5 = (
        session.execute(
            select(EventStudyResultRecord, Filing)
            .join(Filing, Filing.filing_id == EventStudyResultRecord.event_id)
            .where(
                and_(
                    EventStudyResultRecord.entity_id == entity_id,
                    EventStudyResultRecord.horizon_days == 5,
                )
            )
            .order_by(desc(EventStudyResultRecord.event_anchor_utc))
            .limit(100)
        )
        .all()
    )

    t5_complete = sum(1 for r, _ in es_t5 if r.result_status == "COMPLETE" and r.market_car is not None)
    t5_incomplete = sum(1 for r, _ in es_t5 if r.result_status != "COMPLETE")
    t5_vals = [float(r.market_car) for r, _ in es_t5 if r.result_status == "COMPLETE" and r.market_car is not None]
    mean_car_t5 = (sum(t5_vals) / len(t5_vals)) if t5_vals else None

    primary_tkr = next((i.ticker for i in reversed(idents) if i.ticker), str(entity_id)[:8])
    return {
        "source": "mariadb",
        "identity": {
            "entity_id": str(ent.entity_id),
            "primary_ticker": primary_tkr,
            "legal_name": ent.legal_name,
            "market": ent.primary_country,
            "country": ent.country,
            "sector": ent.sector,
            "status": ent.status,
            "cik": ent.cik,
        },
        "identifiers": [
            {
                "identifier_id": str(i.identifier_id),
                "ticker": i.ticker,
                "isin": i.isin,
                "cik": i.cik,
                "exchange": i.exchange,
                "valid_from": i.valid_from.isoformat(),
                "valid_to": i.valid_to.isoformat() if i.valid_to is not None else "OPEN_ENDED",
            }
            for i in idents
        ],
        "metadata_history": [
            {
                "legal_name": m.legal_name,
                "listing_status": m.listing_status,
                "sector": m.sector,
                "primary_exchange": m.primary_exchange,
                "valid_from": m.valid_from.isoformat(),
                "valid_to": m.valid_to.isoformat() if m.valid_to is not None else "OPEN_ENDED",
            }
            for m in meta_rows
        ],
        "corporate_actions": [
            {
                "action_id": str(ca.action_id),
                "action_type": ca.action_type,
                "ex_date": ca.ex_date.isoformat(),
                "split_ratio": float(ca.split_ratio) if ca.split_ratio is not None else None,
                "cash_amount": float(ca.cash_amount) if ca.cash_amount is not None else None,
                "successor_entity_id": str(ca.successor_entity_id) if ca.successor_entity_id else None,
            }
            for ca in ca_rows
        ],
        "filings": [
            {
                "filing_id": str(f.filing_id),
                "filing_type": f.filing_type,
                "exchange": f.exchange,
                "headline": f.headline,
                "published_at_utc": f.published_at_utc.isoformat(),
                "next_exec_session_open_utc": f.next_exec_session_open_utc.isoformat(),
                "source_provider": f.source_provider,
                "source_url": f.source_url,
            }
            for f in filings
        ],
        "forensic_flags": [
            _serialize_forensic_flag(
                fl,
                ent,
                next(
                    (
                        i.ticker
                        for i in idents
                        if i.ticker and is_valid_at(ensure_utc(i.valid_from), i.valid_to, fl.published_at_utc)
                    ),
                    primary_tkr,
                ),
                None,
            )
            for fl in flags
        ],
        "macro_hypotheses": [
            {
                "exposure_id": str(h.exposure_id),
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
            for h in hyps
        ],
        "macro_rolling_history": [
            {
                "factor_id": r.factor_id,
                "window_sessions": r.window_sessions,
                "as_of_utc": r.as_of_utc.isoformat(),
                "valid_from": r.valid_from.isoformat(),
                "valid_to": r.valid_to.isoformat(),
                "sample_size": r.sample_size,
                "rolling_corr_60": r.rolling_corr_60,
                "rolling_corr_252": r.rolling_corr_252,
                "rolling_corr": r.rolling_corr,
                "rolling_beta": r.rolling_beta,
                "p_value": r.newey_west_p if r.newey_west_p is not None else r.p_value,
                "hypothesis_status": r.hypothesis_status or r.exposure_status,
                "calculation_version": r.calculation_version,
            }
            for r in rolls
        ],
        "event_study": {
            "total_t5_rows": len(es_t5),
            "complete_t5": t5_complete,
            "incomplete_t5": t5_incomplete,
            "mean_t5_market_car": mean_car_t5,
            "items": [
                {
                    "event_id": str(r.event_id),
                    "filing_type": f.filing_type,
                    "event_anchor_utc": r.event_anchor_utc.isoformat(),
                    "benchmark_id": r.benchmark_id,
                    "market_car": float(r.market_car) if r.market_car is not None else None,
                    "market_bhar": float(r.market_bhar) if r.market_bhar is not None else None,
                    "sector_car": float(r.sector_car) if r.sector_car is not None else None,
                    "result_status": r.result_status,
                }
                for r, f in es_t5[:40]
            ],
        },
        "predictive_coverage": {
            "eligible_complete_t5_events": t5_complete,
            "incomplete_or_excluded_events": t5_incomplete,
            "latest_oos_runs_verified": int(
                session.execute(select(func.count(ValidationExperimentRun.run_id))).scalar_one() or 0
            ),
            "oos_predictions_stored": int(
                session.execute(
                    select(func.count(PredictivePrediction.pred_id)).where(PredictivePrediction.entity_id == entity_id)
                ).scalar_one()
                or 0
            ),
        },
    }
