from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, Literal, cast
from uuid import UUID, uuid4

import typer
import uvicorn
from alembic import command
from alembic.config import Config
from sqlalchemy import select
from sqlalchemy.orm import Session

from forensics import ForensicService
from macro import (
    RollingExposureEngine,
    build_and_persist_disclosure_hypotheses,
    run_step2_factor_ingestion,
    sync_macro_factor_registry,
)
from pit_research.calendars import ExchangeCalendarService
from pit_research.config import get_settings
from pit_research.db.engine import session_scope
from pit_research.db.models import Entity, SecurityIdentifier, UniverseMembership
from pit_research.db.repositories import (
    create_ingestion_run,
    finalize_ingestion_run,
    record_dq_audits,
    upsert_corporate_actions,
    upsert_filing,
    upsert_ingestion_checkpoint,
    upsert_ohlcv_batch,
)
from pit_research.event_study import EventStudyConfig, HorizonEventStudyService
from pit_research.event_study.service import EventStudyService
from pit_research.forensics import (
    run_india_forensic_detection,
    run_us_forensic_detection,
)
from pit_research.ingestion import (
    DataDomain,
    DataQualityVerifier,
    EntityTarget,
    FailureReason,
    IndiaMarketWorker,
    IngestedCorporateAction,
    IngestedFiling,
    IngestedOhlcvBar,
    IngestionIssue,
    IngestionMetrics,
    ProviderFetchResult,
    RawPayloadStore,
    UsEdgarWorker,
    WorkerStatus,
    YahooFinancePriceProvider,
    generate_ingestion_reports,
    run_daily_ingestion_workflow,
)
from pit_research.macro import RollingMacroExposureEngine
from pit_research.phase2.contracts import ModelFamily, TargetName, ValidationConfig
from pit_research.predictive import PurgedWalkForwardValidator, build_pit_feature_matrix
from pit_research.universe import (
    DEFAULT_UNIVERSE_NAME,
    SANDBOX_48_UNIVERSE_NAME,
    discover_sandbox_universe_48,
    generate_universe_reports,
    load_universe_bundle,
    seed_live_universe,
    validate_bundle,
    validate_universe_in_db,
)
from validation import Step3PurgedWalkForwardEngine

app = typer.Typer(help="Point-in-Time Financial Data Foundation & Event Study CLI")


def build_entity_targets_from_db(
    session: Session,
    market: Literal["US", "IN"] | None = None,
    universe_name: str | None = None,
) -> list[EntityTarget]:
    stmt = select(Entity)
    if universe_name is not None:
        subq = (
            select(UniverseMembership.entity_id)
            .where(UniverseMembership.universe_name == universe_name)
            .distinct()
        )
        stmt = stmt.where(Entity.entity_id.in_(subq))
    if market is not None:
        stmt = stmt.where(Entity.primary_country == market)
    stmt = stmt.order_by(Entity.primary_country.asc(), Entity.source_record_id.asc())
    entities = list(session.execute(stmt).scalars().all())
    if not entities:
        return []

    entity_ids = [e.entity_id for e in entities]
    idents = (
        session.execute(
            select(SecurityIdentifier)
            .where(SecurityIdentifier.entity_id.in_(entity_ids))
            .order_by(SecurityIdentifier.valid_from.desc())
        )
        .scalars()
        .all()
    )
    idents_by_entity: dict[UUID, list[SecurityIdentifier]] = {}
    for ident in idents:
        idents_by_entity.setdefault(ident.entity_id, []).append(ident)

    targets: list[EntityTarget] = []
    for ent in entities:
        ent_idents = idents_by_entity.get(ent.entity_id, [])
        if ent.primary_country == "US":
            primary = next((i for i in ent_idents if i.ticker), None)
            if primary is None or not primary.ticker:
                continue
            targets.append(
                EntityTarget(
                    entity_id=ent.entity_id,
                    market="US",
                    exchange=primary.exchange,
                    ticker=primary.ticker,
                    cik=ent.cik,
                    isin=ent.isin,
                    currency="USD",
                    entity_type=ent.entity_type,
                    status=ent.status,
                )
            )
        else:
            nse_id = next((i for i in ent_idents if i.exchange == "XNSE" and i.ticker), None)
            bse_id = next((i for i in ent_idents if i.exchange == "XBOM" and i.ticker), None)
            primary = nse_id or bse_id or (ent_idents[0] if ent_idents else None)
            if primary is None or not primary.ticker:
                continue
            targets.append(
                EntityTarget(
                    entity_id=ent.entity_id,
                    market="IN",
                    exchange=primary.exchange,
                    ticker=primary.ticker,
                    isin=ent.isin,
                    bse_scrip_code=bse_id.ticker if bse_id is not None else None,
                    currency="INR",
                    entity_type=ent.entity_type,
                    status=ent.status,
                )
            )
    return targets


def _deduplicate_bars(bars: list[IngestedOhlcvBar]) -> list[IngestedOhlcvBar]:
    seen: dict[tuple[UUID, str, datetime, str], IngestedOhlcvBar] = {}
    for bar in bars:
        seen[(bar.entity_id, bar.exchange, bar.timestamp, bar.adjustment_method)] = bar
    return list(seen.values())


def _deduplicate_actions(actions: list[IngestedCorporateAction]) -> list[IngestedCorporateAction]:
    seen: dict[tuple[UUID, str, date, str, str], IngestedCorporateAction] = {}
    for act in actions:
        seen[(act.entity_id, act.action_type, act.ex_date, act.source_provider, act.source_record_id)] = act
    return list(seen.values())


def _deduplicate_filings(filings: list[IngestedFiling]) -> list[IngestedFiling]:
    seen: dict[tuple[str, str], IngestedFiling] = {}
    for filing in filings:
        seen[(filing.source_provider, filing.source_record_id)] = filing
    return list(seen.values())


def _upsert_domain_checkpoint(
    session: Session,
    run_id: UUID,
    target: EntityTarget,
    exchange: str,
    source_provider: str,
    data_domain: DataDomain,
    status: WorkerStatus,
    failure_reason: FailureReason | None,
    last_cursor: str | None,
    last_source_date: date | None,
    records_ingested: int,
    records_rejected: int,
    details: dict[str, Any],
) -> None:
    now_utc = datetime.now(UTC)
    upsert_ingestion_checkpoint(
        session,
        {
            "run_id": run_id,
            "entity_id": target.entity_id,
            "market": target.market,
            "exchange": exchange,
            "source_provider": source_provider,
            "data_domain": data_domain,
            "status": status,
            "failure_reason": failure_reason,
            "last_cursor": last_cursor,
            "last_source_date": last_source_date,
            "records_ingested": records_ingested,
            "records_rejected": records_rejected,
            "last_attempt_utc": now_utc,
            "last_success_utc": now_utc if status in ("OK", "PARTIAL") and records_ingested > 0 else None,
            "details_json": details,
        },
    )


def _persist_us_entity_result(
    session: Session,
    run_id: UUID,
    target: EntityTarget,
    res: ProviderFetchResult,
) -> tuple[int, int, int, int]:
    bars = _deduplicate_bars(res.ohlcv_bars)
    actions = _deduplicate_actions(res.corporate_actions)
    filings = _deduplicate_filings(res.filings)

    upsert_ohlcv_batch(session, [b.model_dump() for b in bars])
    upsert_corporate_actions(session, [a.model_dump() for a in actions])
    for filing in filings:
        upsert_filing(session, filing.model_dump())

    yf_issues = [i for i in res.structured_issues if i.source_provider == "yfinance"]
    yf_non_missing = [b for b in bars if not b.is_missing]
    yf_missing = sum(1 for b in bars if b.is_missing)
    if not bars:
        yf_status: WorkerStatus = "FAILED" if any(i.status == "FAILED" for i in yf_issues) else "PARTIAL"
    elif yf_issues or yf_missing > 0:
        yf_status = "PARTIAL"
    else:
        yf_status = "OK"
    _upsert_domain_checkpoint(
        session=session,
        run_id=run_id,
        target=target,
        exchange=target.exchange,
        source_provider="yfinance",
        data_domain="PRICES",
        status=yf_status,
        failure_reason=yf_issues[0].failure_reason if yf_issues else None,
        last_cursor=str(res.metadata.get("yahoo_symbol") or target.ticker),
        last_source_date=max((b.trade_date for b in yf_non_missing), default=None),
        records_ingested=len(bars),
        records_rejected=0,
        details={
            "ticker": target.ticker,
            "missing_bars": yf_missing,
            "issues": [i.message for i in yf_issues],
        },
    )

    if target.entity_type == "EQUITY":
        sec_issues = [i for i in res.structured_issues if i.source_provider == "sec_edgar"]
        sec_status = cast(WorkerStatus, res.metadata.get("edgar_status") or ("OK" if filings else "PARTIAL"))
        sec_rejected = int(res.metadata.get("rejected_count") or 0)
        _upsert_domain_checkpoint(
            session=session,
            run_id=run_id,
            target=target,
            exchange=target.exchange,
            source_provider="sec_edgar",
            data_domain="FILINGS",
            status=sec_status,
            failure_reason=sec_issues[0].failure_reason if sec_issues else None,
            last_cursor=max((f.accession_number or f.source_record_id for f in filings), default=None),
            last_source_date=max((f.published_at_utc.date() for f in filings), default=None),
            records_ingested=len(filings),
            records_rejected=sec_rejected,
            details={
                "cik": target.cik,
                "pages_fetched": res.metadata.get("pages_fetched", 0),
                "issues": [i.message for i in sec_issues[:20]],
            },
        )

    audit_rows = [
        {
            "run_id": run_id,
            "checked_at_utc": datetime.now(UTC),
            "entity_id": target.entity_id,
            "exchange": i.exchange or target.exchange,
            "domain": "PRICES" if i.source_provider == "yfinance" else "FILINGS",
            "check_name": f"{i.source_provider}_{i.failure_reason.lower()}",
            "severity": "ERROR" if i.status == "FAILED" else "WARNING",
            "status": "BLOCKED" if i.status == "BLOCKED" else "FAIL",
            "details": {"ticker": target.ticker, "message": i.message, **i.details},
            "source_provider": i.source_provider,
        }
        for i in res.structured_issues
        if i.status in ("BLOCKED", "FAILED")
    ]
    if audit_rows:
        record_dq_audits(session, audit_rows)

    return len(filings), len(bars), len(actions), yf_missing


def _persist_india_entity_result(
    session: Session,
    run_id: UUID,
    target: EntityTarget,
    res: ProviderFetchResult,
) -> tuple[int, int, int, int]:
    bars = _deduplicate_bars(res.ohlcv_bars)
    actions = _deduplicate_actions(res.corporate_actions)
    filings = _deduplicate_filings(res.filings)

    upsert_ohlcv_batch(session, [b.model_dump() for b in bars])
    upsert_corporate_actions(session, [a.model_dump() for a in actions])
    for filing in filings:
        upsert_filing(session, filing.model_dump())

    provider_statuses = cast(dict[str, WorkerStatus], res.metadata.get("provider_statuses") or {})
    yf_issues = [i for i in res.structured_issues if i.source_provider == "yfinance"]
    yf_non_missing = [b for b in bars if not b.is_missing]
    yf_missing = sum(1 for b in bars if b.is_missing)
    if "yfinance" in provider_statuses or bars or yf_issues:
        yf_exch = bars[0].exchange if bars else target.exchange
        yf_status = provider_statuses.get("yfinance") or ("OK" if bars and not yf_issues else "FAILED")
        _upsert_domain_checkpoint(
            session=session,
            run_id=run_id,
            target=target,
            exchange=yf_exch,
            source_provider="yfinance",
            data_domain="PRICES",
            status=yf_status,
            failure_reason=yf_issues[0].failure_reason if yf_issues else None,
            last_cursor=target.yahoo_symbol or target.ticker,
            last_source_date=max((b.trade_date for b in yf_non_missing), default=None),
            records_ingested=len(bars),
            records_rejected=0,
            details={
                "ticker": target.ticker,
                "missing_bars": yf_missing,
                "issues": [i.message for i in yf_issues],
            },
        )

    if target.entity_type == "EQUITY":
        for prov, exch in (("nse_india", "XNSE"), ("bse_india", "XBOM"), ("dalalos", "XBOM")):
            if prov not in provider_statuses:
                continue
            prov_filings = [f for f in filings if f.source_provider == prov]
            prov_issues = [i for i in res.structured_issues if i.source_provider == prov]
            prov_rejected = sum(1 for i in prov_issues if i.failure_reason == "PARSING_FAILURE")
            _upsert_domain_checkpoint(
                session=session,
                run_id=run_id,
                target=target,
                exchange=exch,
                source_provider=prov,
                data_domain="FILINGS",
                status=provider_statuses[prov],
                failure_reason=prov_issues[0].failure_reason if prov_issues else None,
                last_cursor=max((f.source_record_id for f in prov_filings), default=None),
                last_source_date=max((f.published_at_utc.date() for f in prov_filings), default=None),
                records_ingested=len(prov_filings),
                records_rejected=prov_rejected,
                details={
                    "ticker": target.ticker,
                    "isin": target.isin,
                    "issues": [i.message for i in prov_issues[:20]],
                },
            )

    audit_rows = [
        {
            "run_id": run_id,
            "checked_at_utc": datetime.now(UTC),
            "entity_id": target.entity_id,
            "exchange": i.exchange or target.exchange,
            "domain": "PRICES" if i.source_provider == "yfinance" else "FILINGS",
            "check_name": f"{i.source_provider}_{i.failure_reason.lower()}",
            "severity": "ERROR" if i.status == "FAILED" else "WARNING",
            "status": "BLOCKED" if i.status == "BLOCKED" else "FAIL",
            "details": {"ticker": target.ticker, "message": i.message, **i.details},
            "source_provider": i.source_provider,
        }
        for i in res.structured_issues
        if i.status in ("BLOCKED", "FAILED")
    ]
    if audit_rows:
        record_dq_audits(session, audit_rows)

    return len(filings), len(bars), len(actions), yf_missing


def _aggregate_run_status(metrics: IngestionMetrics) -> WorkerStatus:
    if metrics.entities_total == 0:
        return "OK"
    if metrics.entities_blocked == metrics.entities_total:
        return "BLOCKED"
    if metrics.entities_failed == metrics.entities_total:
        return "FAILED"
    if metrics.entities_partial > 0 or metrics.entities_blocked > 0 or metrics.entities_failed > 0:
        return "PARTIAL"
    return "OK"


def _accumulate_metrics(
    metrics: IngestionMetrics,
    res: ProviderFetchResult,
    filings_persisted: int,
    bars_persisted: int,
    actions_persisted: int,
    missing_bars: int,
    structured_issues_out: list[IngestionIssue],
) -> None:
    metrics.entities_total += 1
    if res.status == "OK":
        metrics.entities_succeeded += 1
    elif res.status == "PARTIAL":
        metrics.entities_partial += 1
    elif res.status == "BLOCKED":
        metrics.entities_blocked += 1
    else:
        metrics.entities_failed += 1

    metrics.filings_fetched += len(res.filings)
    metrics.filings_persisted += filings_persisted
    metrics.filings_rejected += int(res.metadata.get("rejected_count") or 0)
    metrics.ohlcv_bars_fetched += len(res.ohlcv_bars)
    metrics.ohlcv_bars_persisted += bars_persisted
    metrics.corporate_actions_fetched += len(res.corporate_actions)
    metrics.corporate_actions_persisted += actions_persisted
    metrics.missing_bars_flagged += missing_bars
    metrics.retries_attempted += res.retries_attempted
    metrics.http_requests_total += int(res.metadata.get("http_requests") or 0)

    for issue in res.structured_issues:
        structured_issues_out.append(issue)
        metrics.failure_breakdown[issue.failure_reason] = metrics.failure_breakdown.get(issue.failure_reason, 0) + 1
    for prov, st in (res.metadata.get("provider_statuses") or {}).items():
        metrics.provider_statuses[prov] = st
    if res.metadata.get("edgar_status"):
        metrics.provider_statuses["sec_edgar"] = cast(WorkerStatus, res.metadata["edgar_status"])
    if res.ohlcv_bars:
        metrics.provider_statuses["yfinance"] = "OK"


def run_us_ingestion_pipeline(
    session: Session,
    lookback_days: int = 730,
    universe_name: str | None = None,
    fetch_xbrl_summary: bool = False,
    start_date_override: date | None = None,
    end_date_override: date | None = None,
    run_id_override: UUID | None = None,
    persist_run_record: bool = True,
) -> tuple[IngestionMetrics, list[IngestionIssue]]:
    settings = get_settings()
    store = RawPayloadStore(settings.raw_payload_dir)
    price_provider = YahooFinancePriceProvider(store, processing_version=settings.processing_version)
    us_worker = UsEdgarWorker(
        user_agent=settings.sec_user_agent,
        payload_store=store,
        price_provider=price_provider,
        rate_limit_rps=settings.sec_rate_limit_rps,
        timeout_seconds=settings.http_timeout_seconds,
        processing_version=settings.processing_version,
        fetch_xbrl_summary=fetch_xbrl_summary,
    )
    end_d = end_date_override or datetime.now(UTC).date()
    start_d = start_date_override or (end_d - timedelta(days=lookback_days))
    targets = build_entity_targets_from_db(session, market="US", universe_name=universe_name)

    started_at = datetime.now(UTC)
    run_id = run_id_override or uuid4()
    if persist_run_record:
        create_ingestion_run(
            session,
            {
                "run_id": run_id,
                "pipeline_name": "ingest-us",
                "market": "US",
                "universe_name": universe_name,
                "status": "RUNNING",
                "started_at_utc": started_at,
                "lookback_days": lookback_days,
                "entities_total": len(targets),
                "processing_version": settings.processing_version,
            },
        )
        session.flush()

    metrics = IngestionMetrics(
        run_id=run_id,
        worker_name=us_worker.worker_name,
        market="US",
        started_at_utc=started_at,
    )
    all_issues: list[IngestionIssue] = []

    for target in targets:
        res = us_worker.ingest_entity(target=target, start_date=start_d, end_date=end_d)
        f_cnt, b_cnt, a_cnt, m_cnt = _persist_us_entity_result(session, run_id, target, res)
        _accumulate_metrics(metrics, res, f_cnt, b_cnt, a_cnt, m_cnt, all_issues)
        session.flush()
        typer.echo(
            f"[US] {target.ticker}: status={res.status}, bars={b_cnt}, filings={f_cnt}, "
            f"actions={a_cnt}, issues={len(res.structured_issues)}"
        )

    finished_at = datetime.now(UTC)
    metrics.finished_at_utc = finished_at
    metrics.duration_seconds = max(0.0, (finished_at - started_at).total_seconds())
    final_status = _aggregate_run_status(metrics)
    if persist_run_record:
        finalize_ingestion_run(
            session,
            run_id,
            {
                "status": final_status,
                "finished_at_utc": finished_at,
                "entities_total": metrics.entities_total,
                "entities_succeeded": metrics.entities_succeeded,
                "entities_partial": metrics.entities_partial,
                "entities_blocked": metrics.entities_blocked,
                "entities_failed": metrics.entities_failed,
                "filings_ingested": metrics.filings_persisted,
                "ohlcv_bars_ingested": metrics.ohlcv_bars_persisted,
                "corporate_actions_ingested": metrics.corporate_actions_persisted,
                "missing_bars_flagged": metrics.missing_bars_flagged,
                "metrics_json": metrics.model_dump(mode="json"),
            },
        )
        session.flush()
    return metrics, all_issues


def run_india_ingestion_pipeline(
    session: Session,
    lookback_days: int = 730,
    universe_name: str | None = None,
    include_dalalos: bool = False,
    start_date_override: date | None = None,
    end_date_override: date | None = None,
    run_id_override: UUID | None = None,
    persist_run_record: bool = True,
) -> tuple[IngestionMetrics, list[IngestionIssue]]:
    settings = get_settings()
    store = RawPayloadStore(settings.raw_payload_dir)
    price_provider = YahooFinancePriceProvider(store, processing_version=settings.processing_version)
    in_worker = IndiaMarketWorker(
        payload_store=store,
        price_provider=price_provider,
        timeout_seconds=settings.http_timeout_seconds,
        processing_version=settings.processing_version,
    )
    end_d = end_date_override or datetime.now(UTC).date()
    start_d = start_date_override or (end_d - timedelta(days=lookback_days))
    targets = build_entity_targets_from_db(session, market="IN", universe_name=universe_name)

    started_at = datetime.now(UTC)
    run_id = run_id_override or uuid4()
    if persist_run_record:
        create_ingestion_run(
            session,
            {
                "run_id": run_id,
                "pipeline_name": "ingest-in",
                "market": "IN",
                "universe_name": universe_name,
                "status": "RUNNING",
                "started_at_utc": started_at,
                "lookback_days": lookback_days,
                "entities_total": len(targets),
                "processing_version": settings.processing_version,
            },
        )
        session.flush()

    metrics = IngestionMetrics(
        run_id=run_id,
        worker_name=in_worker.worker_name,
        market="IN",
        started_at_utc=started_at,
    )
    all_issues: list[IngestionIssue] = []

    for target in targets:
        res = in_worker.ingest_entity(
            target=target,
            start_date=start_d,
            end_date=end_d,
            include_prices=True,
            include_nse=True,
            include_bse=True,
            include_dalalos=include_dalalos,
        )
        f_cnt, b_cnt, a_cnt, m_cnt = _persist_india_entity_result(session, run_id, target, res)
        _accumulate_metrics(metrics, res, f_cnt, b_cnt, a_cnt, m_cnt, all_issues)
        session.flush()
        typer.echo(
            f"[IN] {target.ticker}: status={res.status}, bars={b_cnt}, filings={f_cnt}, "
            f"actions={a_cnt}, issues={len(res.structured_issues)}"
        )

    finished_at = datetime.now(UTC)
    metrics.finished_at_utc = finished_at
    metrics.duration_seconds = max(0.0, (finished_at - started_at).total_seconds())
    final_status = _aggregate_run_status(metrics)
    if persist_run_record:
        finalize_ingestion_run(
            session,
            run_id,
            {
                "status": final_status,
                "finished_at_utc": finished_at,
                "entities_total": metrics.entities_total,
                "entities_succeeded": metrics.entities_succeeded,
                "entities_partial": metrics.entities_partial,
                "entities_blocked": metrics.entities_blocked,
                "entities_failed": metrics.entities_failed,
                "filings_ingested": metrics.filings_persisted,
                "ohlcv_bars_ingested": metrics.ohlcv_bars_persisted,
                "corporate_actions_ingested": metrics.corporate_actions_persisted,
                "missing_bars_flagged": metrics.missing_bars_flagged,
                "metrics_json": metrics.model_dump(mode="json"),
            },
        )
        session.flush()
    return metrics, all_issues


def run_sandbox_48_ingestion_pipeline(
    session: Session,
    lookback_days: int = 1825,
    universe_name: str = SANDBOX_48_UNIVERSE_NAME,
    report_dir: Path = Path("reports/ingestion"),
    include_dalalos: bool = False,
    fetch_xbrl_summary: bool = False,
    start_date_override: date | None = None,
    end_date_override: date | None = None,
) -> tuple[IngestionMetrics, list[IngestionIssue], Path, Path]:
    settings = get_settings()
    started_at = datetime.now(UTC)
    run_id = uuid4()

    create_ingestion_run(
        session,
        {
            "run_id": run_id,
            "pipeline_name": "ingest-sandbox-48",
            "market": "ALL",
            "universe_name": universe_name,
            "status": "RUNNING",
            "started_at_utc": started_at,
            "lookback_days": lookback_days,
            "processing_version": settings.processing_version,
        },
    )
    session.flush()

    us_metrics, us_issues = run_us_ingestion_pipeline(
        session=session,
        lookback_days=lookback_days,
        universe_name=universe_name,
        fetch_xbrl_summary=fetch_xbrl_summary,
        start_date_override=start_date_override,
        end_date_override=end_date_override,
        run_id_override=run_id,
        persist_run_record=False,
    )
    in_metrics, in_issues = run_india_ingestion_pipeline(
        session=session,
        lookback_days=lookback_days,
        universe_name=universe_name,
        include_dalalos=include_dalalos,
        start_date_override=start_date_override,
        end_date_override=end_date_override,
        run_id_override=run_id,
        persist_run_record=False,
    )

    combined_issues = [*us_issues, *in_issues]
    combined_breakdown: dict[FailureReason, int] = {}
    for reason, count in us_metrics.failure_breakdown.items():
        combined_breakdown[reason] = combined_breakdown.get(reason, 0) + count
    for reason, count in in_metrics.failure_breakdown.items():
        combined_breakdown[reason] = combined_breakdown.get(reason, 0) + count

    finished_at = datetime.now(UTC)
    combined_metrics = IngestionMetrics(
        run_id=run_id,
        worker_name="sandbox_48_pipeline",
        market="ALL",
        started_at_utc=started_at,
        finished_at_utc=finished_at,
        duration_seconds=max(0.0, (finished_at - started_at).total_seconds()),
        entities_total=us_metrics.entities_total + in_metrics.entities_total,
        entities_succeeded=us_metrics.entities_succeeded + in_metrics.entities_succeeded,
        entities_partial=us_metrics.entities_partial + in_metrics.entities_partial,
        entities_blocked=us_metrics.entities_blocked + in_metrics.entities_blocked,
        entities_failed=us_metrics.entities_failed + in_metrics.entities_failed,
        filings_fetched=us_metrics.filings_fetched + in_metrics.filings_fetched,
        filings_persisted=us_metrics.filings_persisted + in_metrics.filings_persisted,
        filings_rejected=us_metrics.filings_rejected + in_metrics.filings_rejected,
        ohlcv_bars_fetched=us_metrics.ohlcv_bars_fetched + in_metrics.ohlcv_bars_fetched,
        ohlcv_bars_persisted=us_metrics.ohlcv_bars_persisted + in_metrics.ohlcv_bars_persisted,
        corporate_actions_fetched=us_metrics.corporate_actions_fetched + in_metrics.corporate_actions_fetched,
        corporate_actions_persisted=us_metrics.corporate_actions_persisted + in_metrics.corporate_actions_persisted,
        missing_bars_flagged=us_metrics.missing_bars_flagged + in_metrics.missing_bars_flagged,
        retries_attempted=us_metrics.retries_attempted + in_metrics.retries_attempted,
        http_requests_total=us_metrics.http_requests_total + in_metrics.http_requests_total,
        failure_breakdown=combined_breakdown,
        provider_statuses={**us_metrics.provider_statuses, **in_metrics.provider_statuses},
    )

    coverage_path, failure_path = generate_ingestion_reports(
        session=session,
        metrics=combined_metrics,
        output_dir=report_dir,
        structured_issues=combined_issues,
        universe_name=universe_name,
    )

    finalize_ingestion_run(
        session,
        run_id,
        {
            "status": _aggregate_run_status(combined_metrics),
            "finished_at_utc": finished_at,
            "entities_total": combined_metrics.entities_total,
            "entities_succeeded": combined_metrics.entities_succeeded,
            "entities_partial": combined_metrics.entities_partial,
            "entities_blocked": combined_metrics.entities_blocked,
            "entities_failed": combined_metrics.entities_failed,
            "filings_ingested": combined_metrics.filings_persisted,
            "ohlcv_bars_ingested": combined_metrics.ohlcv_bars_persisted,
            "corporate_actions_ingested": combined_metrics.corporate_actions_persisted,
            "missing_bars_flagged": combined_metrics.missing_bars_flagged,
            "metrics_json": combined_metrics.model_dump(mode="json"),
        },
    )
    session.flush()
    return combined_metrics, combined_issues, coverage_path, failure_path


@app.command("db-migrate")
def db_migrate(revision: str = "head") -> None:
    alembic_cfg = Config("alembic.ini")
    command.upgrade(alembic_cfg, revision)
    typer.echo(f"Migrated database to {revision}.")


@app.command("sync-calendars")
def sync_calendars(
    start_date: str = "2020-01-01",
    end_date: str = "2026-12-31",
) -> None:
    s_date = date.fromisoformat(start_date)
    e_date = date.fromisoformat(end_date)
    cal = ExchangeCalendarService()
    with session_scope() as session:
        total = 0
        for exch in ("XNYS", "XNAS", "XNSE", "XBOM"):
            total += cal.sync_to_db(session, exch, s_date, e_date)
    typer.echo(f"Synchronized {total} exchange calendar rows.")


@app.command("seed-universe")
def seed_universe(universe_name: str = DEFAULT_UNIVERSE_NAME) -> None:
    with session_scope() as session:
        counts = seed_live_universe(session, universe_name=universe_name)
    typer.echo(f"Seeded live internet universe {universe_name}: {counts}")


@app.command("seed-sandbox-48")
def seed_sandbox_48(
    universe_name: str = SANDBOX_48_UNIVERSE_NAME,
    report_dir: str = "reports/universe",
) -> None:
    settings = get_settings()
    logs = [f"[{datetime.now(UTC).isoformat()}] CLI seed-sandbox-48 started for {universe_name}"]
    bundle = discover_sandbox_universe_48(
        universe_name=universe_name,
        raw_payload_dir=settings.raw_payload_dir,
        sec_user_agent=settings.sec_user_agent,
    )
    pre_report = validate_bundle(bundle)
    if not pre_report.passed:
        generate_universe_reports(bundle, pre_report, Path(report_dir), logs)
        typer.echo(pre_report.model_dump_json(indent=2))
        raise typer.Exit(code=1)
    with session_scope() as session:
        counts = load_universe_bundle(session, bundle, processing_version=settings.processing_version)
    with session_scope() as session:
        db_report = validate_universe_in_db(session, universe_name)
    logs.append(f"[{datetime.now(UTC).isoformat()}] Counts={counts} Passed={db_report.passed}")
    generate_universe_reports(bundle, db_report, Path(report_dir), logs)
    typer.echo(db_report.model_dump_json(indent=2))
    if not db_report.passed:
        raise typer.Exit(code=1)


@app.command("validate-universe")
def validate_universe(universe_name: str = SANDBOX_48_UNIVERSE_NAME) -> None:
    with session_scope() as session:
        report = validate_universe_in_db(session, universe_name)
    typer.echo(report.model_dump_json(indent=2))
    if not report.passed:
        raise typer.Exit(code=1)


@app.command("ingest-us")
def ingest_us(
    lookback_days: int = 730,
    universe_name: str | None = None,
    fetch_xbrl_summary: bool = False,
) -> None:
    with session_scope() as session:
        metrics, _ = run_us_ingestion_pipeline(
            session=session,
            lookback_days=lookback_days,
            universe_name=universe_name,
            fetch_xbrl_summary=fetch_xbrl_summary,
        )
    typer.echo(metrics.model_dump_json(indent=2))


@app.command("ingest-in")
def ingest_in(
    lookback_days: int = 730,
    universe_name: str | None = None,
    include_dalalos: bool = False,
) -> None:
    with session_scope() as session:
        metrics, _ = run_india_ingestion_pipeline(
            session=session,
            lookback_days=lookback_days,
            universe_name=universe_name,
            include_dalalos=include_dalalos,
        )
    typer.echo(metrics.model_dump_json(indent=2))


@app.command("ingest-sandbox-48")
def ingest_sandbox_48(
    lookback_days: int = 1825,
    universe_name: str = SANDBOX_48_UNIVERSE_NAME,
    report_dir: str = "reports/ingestion",
    include_dalalos: bool = False,
    fetch_xbrl_summary: bool = False,
) -> None:
    with session_scope() as session:
        metrics, _, coverage_path, failure_path = run_sandbox_48_ingestion_pipeline(
            session=session,
            lookback_days=lookback_days,
            universe_name=universe_name,
            report_dir=Path(report_dir),
            include_dalalos=include_dalalos,
            fetch_xbrl_summary=fetch_xbrl_summary,
        )
    typer.echo(f"Coverage report: {coverage_path}")
    typer.echo(f"Failure report: {failure_path}")
    typer.echo(metrics.model_dump_json(indent=2))


@app.command("verify-dq")
def verify_dq() -> None:
    with session_scope() as session:
        report = DataQualityVerifier().run_db_verification(session, persist=True)
    typer.echo(f"DQ run {report.run_id}: passed={report.passed}, failed={report.failed}, blocked={report.blocked}")


@app.command("ingest-daily")
def ingest_daily(
    universe_name: str = SANDBOX_48_UNIVERSE_NAME,
    overlap_days: int = 3,
    default_lookback_days: int = 7,
    include_prices: bool = True,
    report_dir: str = "reports/ingestion/daily",
) -> None:
    with session_scope() as session:
        summary = run_daily_ingestion_workflow(
            session=session,
            universe_name=universe_name,
            overlap_days=overlap_days,
            default_lookback_days=default_lookback_days,
            include_prices=include_prices,
            report_dir=Path(report_dir),
        )
    typer.echo(summary.model_dump_json(indent=2))
    if summary.status == "FAILED":
        raise typer.Exit(code=1)


@app.command("sync-live")
def sync_live(lookback_days: int = 730) -> None:
    seed_universe()
    ingest_us(lookback_days=lookback_days)
    ingest_in(lookback_days=lookback_days)
    verify_dq()


@app.command("run-event-study")
def run_event_study(
    name: str,
    market: str,
    benchmark_entity_id: str,
) -> None:
    cfg = EventStudyConfig(
        name=name,
        market=cast(Literal["US", "IN"], market),
        benchmark_entity_id=UUID(benchmark_entity_id),
    )
    with session_scope() as session:
        result = EventStudyService().execute_and_persist(session, cfg)
    typer.echo(f"Event study {result.run_id}: valid={result.n_events_valid}, skipped={len(result.skipped_events)}")


@app.command("run-horizon-study")
def run_horizon_study(
    market: str | None = None,
    limit: int = 500,
    report_dir: str = "reports/analytics",
    sync_benchmarks: bool = True,
    max_event_date: str | None = None,
) -> None:
    mkt_arg: Literal["US", "IN"] | None = None
    if market is not None:
        norm = market.upper()
        if norm not in ("US", "IN"):
            raise typer.BadParameter("market must be 'US' or 'IN'")
        mkt_arg = cast(Literal["US", "IN"], norm)
    max_dt = date.fromisoformat(max_event_date) if max_event_date else None
    with session_scope() as session:
        outputs = HorizonEventStudyService().run_for_database_filings(
            session=session,
            market=mkt_arg,
            limit=limit,
            sync_benchmarks=sync_benchmarks,
            report_dir=Path(report_dir),
            max_event_date=max_dt,
        )
    by_st: dict[str, int] = {}
    for row in outputs:
        by_st[row.result_status] = by_st.get(row.result_status, 0) + 1
    typer.echo(f"Persisted {len(outputs)} horizon event study results: {by_st}")


@app.command("serve")
def serve() -> None:
    settings = get_settings()
    uvicorn.run("pit_research.api.app:app", host=settings.api_host, port=settings.api_port, reload=False)


@app.command("run-forensics")
def run_forensics(
    market: str = "ALL",
    fetch_xbrl: bool = True,
    fetch_live_submissions: bool = True,
) -> None:
    import json

    norm = market.upper()
    if norm not in ("ALL", "US", "IN"):
        raise typer.BadParameter("market must be 'ALL', 'US', or 'IN'")
    out: dict[str, Any] = {}
    with session_scope() as session:
        if norm in ("ALL", "US"):
            us_res = run_us_forensic_detection(
                session,
                fetch_xbrl=fetch_xbrl,
                fetch_live_submissions=fetch_live_submissions,
            )
            out["US"] = {
                "entities_evaluated": us_res.entities_evaluated,
                "flags_triggered": us_res.flags_triggered,
                "flags_indeterminate": us_res.flags_indeterminate,
                "issues": us_res.issues[:10],
            }
        if norm in ("ALL", "IN"):
            in_res = run_india_forensic_detection(session)
            out["IN"] = {
                "entities_evaluated": in_res.entities_evaluated,
                "flags_triggered": in_res.flags_triggered,
                "flags_indeterminate": in_res.flags_indeterminate,
                "entities_with_filings": in_res.entities_with_filings,
                "entities_with_zero_filings": in_res.entities_with_zero_filings,
                "zero_filing_entities": in_res.zero_filing_entities,
                "flags_by_rule": in_res.flags_by_rule,
            }
    typer.echo(json.dumps(out, indent=2))


@app.command("run-step1-forensics")
def run_step1_forensics(
    market: str = "ALL",
    include_live_feeds: bool = False,
    fetch_documents: bool = False,
    fetch_xbrl: bool = False,
) -> None:
    norm = market.upper()
    if norm not in ("ALL", "US", "IN"):
        raise typer.BadParameter("market must be 'ALL', 'US', or 'IN'")
    service = ForensicService()
    with session_scope() as session:
        summary = service.execute_and_persist(
            session,
            market=cast(Literal["ALL", "US", "IN"], norm),
            include_live_feeds=include_live_feeds,
            fetch_documents=fetch_documents,
            fetch_xbrl=fetch_xbrl,
        )
    typer.echo(summary.model_dump_json(indent=2))


@app.command("sync-macro")
def sync_macro(
    lookback_days: int = 730,
    min_obs: int = 20,
) -> None:
    import json

    engine = RollingMacroExposureEngine()
    with session_scope() as session:
        sync_res = engine.sync_macro_factors(session, lookback_days=lookback_days)
        exp_res = engine.compute_and_persist_macro_exposures(
            session,
            window_sessions=(60, 120),
            min_obs=min_obs,
        )
    typer.echo(json.dumps({"sync": sync_res, "exposures": exp_res}, indent=2))


@app.command("sync-step2-factors")
def sync_step2_factors(
    lookback_days: int = 730,
    alfred_vintages: str = "",
    include_treasury: bool = True,
) -> None:
    import json

    vintage_dates = [date.fromisoformat(d.strip()) for d in alfred_vintages.split(",") if d.strip()]
    with session_scope() as session:
        summary = run_step2_factor_ingestion(
            session,
            lookback_days=lookback_days,
            alfred_vintage_dates=vintage_dates or None,
            include_treasury_cross_check=include_treasury,
        )
    typer.echo(json.dumps(summary, indent=2, default=str))


@app.command("sync-step2-hypotheses")
def sync_step2_hypotheses(
    include_sec_geography: bool = True,
    max_sec_entities: int = 24,
) -> None:
    import json

    with session_scope() as session:
        sync_macro_factor_registry(session)
        summary = build_and_persist_disclosure_hypotheses(
            session,
            include_sec_geography=include_sec_geography,
            max_sec_entities=max_sec_entities,
        )
    typer.echo(json.dumps(summary, indent=2, default=str))


@app.command("run-step2-macro")
def run_step2_macro(
    lookback_days: int = 730,
    alfred_vintages: str = "",
    include_sec_geography: bool = True,
    max_sec_entities: int = 24,
    sync_factors: bool = True,
    sync_hypotheses: bool = True,
) -> None:
    import json

    vintage_dates = [date.fromisoformat(d.strip()) for d in alfred_vintages.split(",") if d.strip()]
    out: dict[str, Any] = {}
    with session_scope() as session:
        sync_macro_factor_registry(session)
        if sync_factors:
            out["factors"] = run_step2_factor_ingestion(
                session,
                lookback_days=lookback_days,
                alfred_vintage_dates=vintage_dates or None,
                include_treasury_cross_check=True,
            )
        if sync_hypotheses:
            out["hypotheses"] = build_and_persist_disclosure_hypotheses(
                session,
                include_sec_geography=include_sec_geography,
                max_sec_entities=max_sec_entities,
            )
        engine = RollingExposureEngine()
        out["rolling"] = engine.run_all_entities(session)
    typer.echo(json.dumps(out, indent=2, default=str))


@app.command("run-predictive")
def run_predictive(
    target: str = "all",
    n_splits: int = 5,
    purge_sessions: int = 30,
    embargo_sessions: int = 30,
    min_train_events: int = 120,
) -> None:
    import json

    target_map: list[tuple[TargetName, ModelFamily, int]] = [
        ("market_car_t5", "OLS_LINEAR", 5),
        ("market_car_t30", "OLS_LINEAR", 30),
        ("dir_t5", "LOGIT_BINARY", 5),
        ("dir_t30", "LOGIT_BINARY", 30),
    ]
    if target != "all":
        matched = [t for t in target_map if t[0] == target]
        if not matched:
            raise typer.BadParameter("target must be all, market_car_t5, market_car_t30, dir_t5, or dir_t30")
        target_map = matched

    validator = PurgedWalkForwardValidator()
    results_out: list[dict[str, Any]] = []
    with session_scope() as session:
        for tgt_name, model_fam, horizon in target_map:
            features = build_pit_feature_matrix(session, target_name=tgt_name)
            cfg = ValidationConfig(
                run_name=f"phase2_{tgt_name}",
                target_name=tgt_name,
                horizon_days=horizon,
                model_family=model_fam,
                purge_sessions=max(purge_sessions, horizon),
                embargo_sessions=max(embargo_sessions, 30),
                min_train_events=min_train_events,
                n_splits=n_splits,
            )
            summary = validator.run_and_persist(session, features, cfg)
            results_out.append(
                {
                    "run_id": str(summary.run_id),
                    "target_name": tgt_name,
                    "model_family": model_fam,
                    "n_events": len(features),
                    "n_folds": len(summary.folds),
                    "n_predictions": len(summary.predictions),
                    "overall_metrics": summary.overall_metrics,
                    "leakage_audit_passed": summary.leakage_audit.passed,
                    "leakage_failures": summary.leakage_audit.failures,
                }
            )
    typer.echo(json.dumps(results_out, indent=2))


@app.command("run-step3-validation")
def run_step3_validation(
    market: str | None = None,
    n_splits: int = 5,
    min_train_events: int = 300,
    embargo_sessions: int = 5,
    calculation_version: str = "step3_val_v1.0.0",
) -> None:
    import json

    mkt_arg: Literal["US", "IN"] | None = None
    if market is not None:
        norm = market.upper()
        if norm not in ("US", "IN"):
            raise typer.BadParameter("market must be 'US' or 'IN'")
        mkt_arg = cast(Literal["US", "IN"], norm)

    engine = Step3PurgedWalkForwardEngine()
    with session_scope() as session:
        suite = engine.run_and_persist_from_db(
            session,
            market=mkt_arg,
            n_splits=n_splits,
            min_train_events=min_train_events,
            embargo_sessions=embargo_sessions,
            calculation_version=calculation_version,
        )
    summary = {
        "dataset_total_events": suite.dataset_total_events,
        "dataset_labeled_events": suite.dataset_labeled_events,
        "experiments": {
            code: {
                "run_id": str(exp.run_id),
                "model_type": exp.config.model_type,
                "leakage_audit_passed": exp.leakage_audit.passed,
                "aggregate_metrics": exp.aggregate_metrics,
            }
            for code, exp in suite.experiments.items()
        },
        "baseline_comparison": suite.baseline_comparison,
    }
    typer.echo(json.dumps(summary, indent=2, default=str))


@app.command("run-phase2")
def run_phase2(lookback_days: int = 730, fetch_xbrl: bool = True) -> None:
    run_forensics(market="ALL", fetch_xbrl=fetch_xbrl, fetch_live_submissions=True)
    sync_macro(lookback_days=lookback_days)
    run_predictive(target="all")
