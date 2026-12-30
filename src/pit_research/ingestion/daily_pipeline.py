from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, Literal
from uuid import UUID, uuid4

from pydantic import BaseModel, Field
from sqlalchemy import and_, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from pit_research.calendars import map_to_next_exec_session
from pit_research.config import get_settings
from pit_research.db.models import (
    Entity,
    ExchangeCalendar,
    Filing,
    IngestionCheckpoint,
    SecurityIdentifier,
    UniverseMembership,
)
from pit_research.db.repositories import (
    create_ingestion_run,
    finalize_ingestion_run,
    get_latest_ingestion_run,
    list_ingestion_checkpoints,
    record_dq_audits,
    upsert_corporate_actions,
    upsert_filing,
    upsert_ingestion_checkpoint,
    upsert_ohlcv_batch,
)
from pit_research.db.temporal import ensure_utc, is_valid_at
from pit_research.ingestion.base import IngestedFiling, RawPayloadStore
from pit_research.ingestion.contracts import (
    DataDomain,
    EntityTarget,
    IngestionIssue,
    IngestionMetrics,
    ProviderFetchResult,
    WorkerStatus,
)
from pit_research.ingestion.india_market import IndiaMarketWorker
from pit_research.ingestion.market_prices import YahooFinancePriceProvider
from pit_research.ingestion.quality import DataQualityVerifier
from pit_research.ingestion.sec_edgar import UsEdgarWorker
from pit_research.universe.definitions import SANDBOX_48_UNIVERSE_NAME

AlertCode = Literal[
    "PROVIDER_UNAVAILABLE",
    "UNEXPECTED_ZERO_RECORD_INGESTION",
    "TIMESTAMP_VALIDATION_FAILURE",
    "IDENTIFIER_MAPPING_FAILURE",
    "DUPLICATE_CONFLICTS",
    "DATABASE_PERSISTENCE_FAILURE",
    "CALENDAR_INCONSISTENCY",
]


class DailyAlert(BaseModel):
    code: AlertCode
    severity: Literal["WARNING", "ERROR", "CRITICAL"]
    provider: str | None = None
    message: str
    details: dict[str, Any] = Field(default_factory=dict)


class DailyIngestionSummary(BaseModel):
    run_id: UUID
    run_date_utc: date
    started_at_utc: datetime
    finished_at_utc: datetime
    duration_seconds: float
    status: WorkerStatus
    universe_name: str
    checkpoint_window_start: date
    checkpoint_window_end: date
    lookback_overlap_days: int
    records_retrieved: int = 0
    records_inserted: int = 0
    records_updated: int = 0
    duplicates_ignored: int = 0
    records_rejected: int = 0
    ohlcv_bars_retrieved: int = 0
    ohlcv_bars_persisted: int = 0
    corporate_actions_persisted: int = 0
    failed_providers: list[str] = Field(default_factory=list)
    data_quality_warnings: list[str] = Field(default_factory=list)
    alerts: list[DailyAlert] = Field(default_factory=list)
    pit_checks_passed: int = 0
    pit_checks_failed: int = 0
    pit_checks_blocked: int = 0
    provider_breakdown: dict[str, dict[str, Any]] = Field(default_factory=dict)
    report_json_path: str | None = None
    report_md_path: str | None = None


def compute_checkpoint_window(
    checkpoints: list[IngestionCheckpoint],
    today_utc: date,
    overlap_days: int = 3,
    default_lookback_days: int = 7,
    max_lookback_days: int = 30,
) -> tuple[date, date]:
    filing_dates = [
        c.last_source_date
        for c in checkpoints
        if c.data_domain == "FILINGS" and c.last_source_date is not None and c.last_source_date <= today_utc
    ]
    if not filing_dates:
        return today_utc - timedelta(days=default_lookback_days), today_utc
    watermark = max(filing_dates)
    start = watermark - timedelta(days=max(0, overlap_days))
    earliest_allowed = today_utc - timedelta(days=max_lookback_days)
    if start < earliest_allowed:
        start = earliest_allowed
    if start > today_utc:
        start = today_utc - timedelta(days=overlap_days)
    return start, today_utc


def classify_and_validate_filings(
    session: Session,
    filings: list[IngestedFiling],
    idents_by_entity: dict[UUID, list[SecurityIdentifier]],
    calendar_sessions: dict[tuple[str, date], ExchangeCalendar],
    existing_by_source: dict[tuple[str, str], tuple[str, datetime, datetime]],
    existing_by_accession: dict[tuple[str, str], str],
    retrieved_at_ref: datetime,
) -> tuple[list[IngestedFiling], int, int, int, int, list[DailyAlert], list[str]]:
    alerts: list[DailyAlert] = []
    warnings: list[str] = []
    to_persist: list[IngestedFiling] = []

    seen_batch: dict[tuple[str, str], IngestedFiling] = {}
    batch_acc_seen: dict[tuple[str, str], str] = {}

    duplicates_ignored = 0
    records_rejected = 0
    records_inserted = 0
    records_updated = 0

    for filing in filings:
        key = (filing.source_provider, filing.source_record_id)
        if key in seen_batch:
            duplicates_ignored += 1
            continue

        if filing.accession_number:
            acc_key = (filing.source_provider, filing.accession_number)
            if acc_key in batch_acc_seen and batch_acc_seen[acc_key] != filing.source_record_id:
                records_rejected += 1
                alerts.append(
                    DailyAlert(
                        code="DUPLICATE_CONFLICTS",
                        severity="ERROR",
                        provider=filing.source_provider,
                        message=(
                            f"Duplicate accession_number conflict in batch for {filing.accession_number}"
                        ),
                        details={
                            "source_record_id": filing.source_record_id,
                            "existing_source_record_id": batch_acc_seen[acc_key],
                        },
                    )
                )
                continue
            existing_acc_src = existing_by_accession.get(acc_key)
            if existing_acc_src is not None and existing_acc_src != filing.source_record_id:
                records_rejected += 1
                alerts.append(
                    DailyAlert(
                        code="DUPLICATE_CONFLICTS",
                        severity="ERROR",
                        provider=filing.source_provider,
                        message=f"DB accession conflict on {filing.accession_number}",
                        details={
                            "incoming_source_record_id": filing.source_record_id,
                            "db_source_record_id": existing_acc_src,
                        },
                    )
                )
                continue
            batch_acc_seen[acc_key] = filing.source_record_id

        if (
            filing.published_at_utc.tzinfo is None
            or filing.source_published_at.tzinfo is None
            or filing.next_exec_session_open_utc.tzinfo is None
        ):
            records_rejected += 1
            alerts.append(
                DailyAlert(
                    code="TIMESTAMP_VALIDATION_FAILURE",
                    severity="CRITICAL",
                    provider=filing.source_provider,
                    message=f"Naive datetime rejected on {filing.source_record_id}",
                )
            )
            continue

        pub_utc = ensure_utc(filing.published_at_utc)
        exec_utc = ensure_utc(filing.next_exec_session_open_utc)
        if pub_utc > ensure_utc(retrieved_at_ref) + timedelta(minutes=5):
            records_rejected += 1
            alerts.append(
                DailyAlert(
                    code="TIMESTAMP_VALIDATION_FAILURE",
                    severity="CRITICAL",
                    provider=filing.source_provider,
                    message=f"Future publication timestamp rejected on {filing.source_record_id}",
                    details={"published_at_utc": pub_utc.isoformat()},
                )
            )
            continue

        if exec_utc < pub_utc:
            records_rejected += 1
            alerts.append(
                DailyAlert(
                    code="TIMESTAMP_VALIDATION_FAILURE",
                    severity="CRITICAL",
                    provider=filing.source_provider,
                    message=f"Look-ahead violation on {filing.source_record_id}",
                    details={
                        "published_at_utc": pub_utc.isoformat(),
                        "next_exec_session_open_utc": exec_utc.isoformat(),
                    },
                )
            )
            continue

        if (
            filing.filing_type in ("10-K", "10-Q", "10-K/A", "10-Q/A")
            and filing.reporting_period_end is not None
            and pub_utc.date() == filing.reporting_period_end
        ):
            records_rejected += 1
            alerts.append(
                DailyAlert(
                    code="TIMESTAMP_VALIDATION_FAILURE",
                    severity="ERROR",
                    provider=filing.source_provider,
                    message=(
                        f"Publication date equals reporting_period_end on periodic filing {filing.source_record_id}"
                    ),
                )
            )
            continue

        cal_row = calendar_sessions.get((filing.exchange, filing.next_exec_session_date))
        if cal_row is not None:
            if not cal_row.is_trading_day or ensure_utc(cal_row.session_open_utc) != exec_utc:
                records_rejected += 1
                alerts.append(
                    DailyAlert(
                        code="CALENDAR_INCONSISTENCY",
                        severity="CRITICAL",
                        provider=filing.source_provider,
                        message=(
                            f"Execution session mismatch against exchange_calendar on {filing.source_record_id}"
                        ),
                        details={
                            "exchange": filing.exchange,
                            "next_exec_session_date": filing.next_exec_session_date.isoformat(),
                        },
                    )
                )
                continue
        else:
            try:
                mapped = map_to_next_exec_session(filing.exchange, pub_utc)
                if mapped.next_exec_session_open_utc != exec_utc:
                    records_rejected += 1
                    alerts.append(
                        DailyAlert(
                            code="CALENDAR_INCONSISTENCY",
                            severity="ERROR",
                            provider=filing.source_provider,
                            message=f"Deterministic calendar mapping mismatch on {filing.source_record_id}",
                        )
                    )
                    continue
            except Exception as exc:
                records_rejected += 1
                alerts.append(
                    DailyAlert(
                        code="CALENDAR_INCONSISTENCY",
                        severity="ERROR",
                        provider=filing.source_provider,
                        message=f"Calendar mapping failed on {filing.source_record_id}: {exc}",
                    )
                )
                continue

        ent_idents = idents_by_entity.get(filing.entity_id, [])
        pit_match = next(
            (
                i
                for i in ent_idents
                if i.exchange == filing.exchange
                and is_valid_at(ensure_utc(i.valid_from), i.valid_to, pub_utc)
            ),
            None,
        )
        if pit_match is None and not ent_idents:
            warnings.append(
                f"Identifier mapping warning: no historical SecurityIdentifier on {filing.entity_id}"
            )
            alerts.append(
                DailyAlert(
                    code="IDENTIFIER_MAPPING_FAILURE",
                    severity="WARNING",
                    provider=filing.source_provider,
                    message=f"Missing historical identifier for entity {filing.entity_id}",
                    details={"source_record_id": filing.source_record_id, "exchange": filing.exchange},
                )
            )

        seen_batch[key] = filing
        existing = existing_by_source.get(key)
        if existing is None:
            records_inserted += 1
            to_persist.append(filing)
        else:
            db_sha, db_pub, db_exec = existing
            if (
                db_sha == filing.payload_sha256
                and ensure_utc(db_pub) == pub_utc
                and ensure_utc(db_exec) == exec_utc
            ):
                duplicates_ignored += 1
            else:
                records_updated += 1
                to_persist.append(filing)

    return (
        to_persist,
        records_inserted,
        records_updated,
        duplicates_ignored,
        records_rejected,
        alerts,
        warnings,
    )


def _write_daily_reports(summary: DailyIngestionSummary, out_dir: Path) -> tuple[Path, Path]:
    out_dir.mkdir(parents=True, exist_ok=True)
    day_str = summary.run_date_utc.isoformat()
    json_path = out_dir / f"daily_summary_{day_str}.json"
    md_path = out_dir / f"daily_summary_{day_str}.md"
    latest_json = out_dir / "latest.json"
    latest_md = out_dir / "latest.md"

    payload_text = summary.model_dump_json(indent=2)
    json_path.write_text(payload_text, encoding="utf-8")
    latest_json.write_text(payload_text, encoding="utf-8")

    lines = [
        f"# Daily PiT Ingestion Summary ({day_str})",
        "",
        f"- **Run ID:** `{summary.run_id}`",
        f"- **Status:** `{summary.status}`",
        f"- **Universe:** `{summary.universe_name}`",
        f"- **Checkpoint Window:** `{summary.checkpoint_window_start}` -> `{summary.checkpoint_window_end}` "
        f"(overlap `{summary.lookback_overlap_days}` days)",
        f"- **Duration (s):** `{summary.duration_seconds:.2f}`",
        "",
        "## Record Accounting",
        "",
        f"- **Records Retrieved:** `{summary.records_retrieved}`",
        f"- **Records Inserted:** `{summary.records_inserted}`",
        f"- **Records Updated:** `{summary.records_updated}`",
        f"- **Duplicates Ignored:** `{summary.duplicates_ignored}`",
        f"- **Records Rejected:** `{summary.records_rejected}`",
        f"- **OHLCV Bars Retrieved / Persisted:** `{summary.ohlcv_bars_retrieved}` / `{summary.ohlcv_bars_persisted}`",
        f"- **Corporate Actions Persisted:** `{summary.corporate_actions_persisted}`",
        f"- **PiT Integrity Checks:** `{summary.pit_checks_passed}` passed, "
        f"`{summary.pit_checks_failed}` failed, `{summary.pit_checks_blocked}` blocked",
        f"- **Failed Providers:** `{summary.failed_providers or ['NONE']}`",
        "",
        "## Alerts",
        "",
    ]
    if summary.alerts:
        for alert in summary.alerts:
            lines.append(
                f"- **[{alert.severity}] `{alert.code}`** ({alert.provider or 'system'}): {alert.message}"
            )
    else:
        lines.append("- None triggered.")

    lines.extend(["", "## Data-Quality Warnings", ""])
    if summary.data_quality_warnings:
        for w in summary.data_quality_warnings:
            lines.append(f"- {w}")
    else:
        lines.append("- None.")

    md_text = "\n".join(lines) + "\n"
    md_path.write_text(md_text, encoding="utf-8")
    latest_md.write_text(md_text, encoding="utf-8")
    return json_path, md_path


def _load_targets(session: Session, universe_name: str) -> list[EntityTarget]:
    subq = (
        select(UniverseMembership.entity_id)
        .where(UniverseMembership.universe_name == universe_name)
        .distinct()
    )
    entities = (
        session.execute(
            select(Entity)
            .where(Entity.entity_id.in_(subq))
            .order_by(Entity.primary_country.asc(), Entity.source_record_id.asc())
        )
        .scalars()
        .all()
    )
    if not entities:
        return []
    eids = [e.entity_id for e in entities]
    idents = (
        session.execute(
            select(SecurityIdentifier)
            .where(SecurityIdentifier.entity_id.in_(eids))
            .order_by(SecurityIdentifier.valid_to.is_(None).desc(), SecurityIdentifier.valid_from.desc())
        )
        .scalars()
        .all()
    )
    by_ent: dict[UUID, list[SecurityIdentifier]] = {}
    for ident in idents:
        by_ent.setdefault(ident.entity_id, []).append(ident)

    targets: list[EntityTarget] = []
    for ent in entities:
        ent_idents = by_ent.get(ent.entity_id, [])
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


def run_daily_ingestion_workflow(
    session: Session,
    universe_name: str = SANDBOX_48_UNIVERSE_NAME,
    overlap_days: int = 3,
    default_lookback_days: int = 7,
    include_prices: bool = True,
    report_dir: Path = Path("reports/ingestion/daily"),
) -> DailyIngestionSummary:
    settings = get_settings()
    started_at = datetime.now(UTC)
    run_id = uuid4()
    today_utc = started_at.date()

    latest_run = get_latest_ingestion_run(session, pipeline_name="ingest-daily")
    checkpoints = list_ingestion_checkpoints(session)
    start_date, end_date = compute_checkpoint_window(
        checkpoints,
        today_utc=today_utc,
        overlap_days=overlap_days,
        default_lookback_days=default_lookback_days,
    )
    if latest_run is not None and latest_run.started_at_utc.date() == today_utc:
        start_date = min(start_date, today_utc - timedelta(days=overlap_days))

    create_ingestion_run(
        session,
        {
            "run_id": run_id,
            "pipeline_name": "ingest-daily",
            "market": "ALL",
            "universe_name": universe_name,
            "status": "RUNNING",
            "started_at_utc": started_at,
            "lookback_days": max(1, (end_date - start_date).days),
            "processing_version": settings.processing_version,
        },
    )
    session.flush()

    store = RawPayloadStore(settings.raw_payload_dir)
    price_provider = YahooFinancePriceProvider(store, processing_version=settings.processing_version)
    us_worker = UsEdgarWorker(
        user_agent=settings.sec_user_agent,
        payload_store=store,
        price_provider=price_provider,
        rate_limit_rps=settings.sec_rate_limit_rps,
        timeout_seconds=settings.http_timeout_seconds,
        processing_version=settings.processing_version,
    )
    in_worker = IndiaMarketWorker(
        payload_store=store,
        price_provider=price_provider,
        timeout_seconds=settings.http_timeout_seconds,
        processing_version=settings.processing_version,
    )

    targets = _load_targets(session, universe_name)
    entity_ids = [t.entity_id for t in targets]

    idents_by_entity: dict[UUID, list[SecurityIdentifier]] = {}
    if entity_ids:
        for ident in (
            session.execute(select(SecurityIdentifier).where(SecurityIdentifier.entity_id.in_(entity_ids)))
            .scalars()
            .all()
        ):
            idents_by_entity.setdefault(ident.entity_id, []).append(ident)

    cal_rows = (
        session.execute(
            select(ExchangeCalendar).where(
                and_(
                    ExchangeCalendar.session_date >= start_date - timedelta(days=5),
                    ExchangeCalendar.session_date <= end_date + timedelta(days=21),
                )
            )
        )
        .scalars()
        .all()
    )
    calendar_sessions: dict[tuple[str, date], ExchangeCalendar] = {
        (r.exchange, r.session_date): r for r in cal_rows
    }

    existing_filings = session.execute(
        select(
            Filing.source_provider,
            Filing.source_record_id,
            Filing.accession_number,
            Filing.payload_sha256,
            Filing.published_at_utc,
            Filing.next_exec_session_open_utc,
        )
    ).all()
    existing_by_source: dict[tuple[str, str], tuple[str, datetime, datetime]] = {
        (r[0], r[1]): (r[3], r[4], r[5]) for r in existing_filings
    }
    existing_by_accession: dict[tuple[str, str], str] = {
        (r[0], r[2]): r[1] for r in existing_filings if r[2] is not None
    }

    all_filings: list[IngestedFiling] = []
    all_bars: list[Any] = []
    all_actions: list[Any] = []
    all_issues: list[IngestionIssue] = []
    provider_stats: dict[str, dict[str, Any]] = {}
    failed_providers_set: set[str] = set()
    dq_warnings: list[str] = []
    alerts: list[DailyAlert] = []
    checkpoint_updates: list[tuple[EntityTarget, ProviderFetchResult]] = []

    metrics = IngestionMetrics(
        run_id=run_id,
        worker_name="daily_ingestion_pipeline",
        market="ALL",
        started_at_utc=started_at,
    )

    for target in targets:
        metrics.entities_total += 1
        if target.market == "US":
            res = us_worker.ingest_entity(
                target=target,
                start_date=start_date,
                end_date=end_date,
            )
        else:
            res = in_worker.ingest_entity(
                target=target,
                start_date=start_date,
                end_date=end_date,
                include_prices=include_prices,
                include_nse=True,
                include_bse=True,
                include_dalalos=False,
            )

        checkpoint_updates.append((target, res))
        if res.status == "OK":
            metrics.entities_succeeded += 1
        elif res.status == "PARTIAL":
            metrics.entities_partial += 1
        elif res.status == "BLOCKED":
            metrics.entities_blocked += 1
        else:
            metrics.entities_failed += 1

        metrics.retries_attempted += res.retries_attempted
        all_filings.extend(res.filings)
        all_bars.extend(res.ohlcv_bars)
        all_actions.extend(res.corporate_actions)
        all_issues.extend(res.structured_issues)

        prov_map = res.metadata.get("provider_statuses") or {res.provider: res.status}
        for p_name, p_st in prov_map.items():
            st_bucket = provider_stats.setdefault(
                p_name, {"ok": 0, "partial": 0, "blocked": 0, "failed": 0, "filings": 0}
            )
            st_bucket[p_st.lower()] = st_bucket.get(p_st.lower(), 0) + 1
            if p_st == "BLOCKED":
                failed_providers_set.add(p_name)

        for f in res.filings:
            p_bucket = provider_stats.setdefault(
                f.source_provider, {"ok": 0, "partial": 0, "blocked": 0, "failed": 0, "filings": 0}
            )
            p_bucket["filings"] += 1

        for issue in res.structured_issues:
            metrics.failure_breakdown[issue.failure_reason] = (
                metrics.failure_breakdown.get(issue.failure_reason, 0) + 1
            )
            if issue.status in ("BLOCKED", "FAILED"):
                dq_warnings.append(f"{issue.source_provider} [{issue.ticker}]: {issue.message}")
                if issue.failure_reason == "SOURCE_INACCESSIBLE" or issue.status == "BLOCKED":
                    failed_providers_set.add(issue.source_provider)

    for prov in sorted(failed_providers_set):
        alerts.append(
            DailyAlert(
                code="PROVIDER_UNAVAILABLE",
                severity="ERROR",
                provider=prov,
                message=f"Provider '{prov}' reported BLOCKED/FAILED responses during daily ingestion.",
                details=provider_stats.get(prov, {}),
            )
        )

    if len(all_filings) == 0 and len(targets) > 0:
        alerts.append(
            DailyAlert(
                code="UNEXPECTED_ZERO_RECORD_INGESTION",
                severity="CRITICAL",
                message=(
                    f"Zero filings retrieved across {len(targets)} targets in window [{start_date}, {end_date}]."
                ),
            )
        )

    (
        to_persist_filings,
        inserted_cnt,
        updated_cnt,
        dup_ignored_cnt,
        rejected_cnt,
        val_alerts,
        val_warnings,
    ) = classify_and_validate_filings(
        session=session,
        filings=all_filings,
        idents_by_entity=idents_by_entity,
        calendar_sessions=calendar_sessions,
        existing_by_source=existing_by_source,
        existing_by_accession=existing_by_accession,
        retrieved_at_ref=datetime.now(UTC),
    )
    alerts.extend(val_alerts)
    dq_warnings.extend(val_warnings)

    dedup_bars: dict[tuple[UUID, str, datetime, str], Any] = {}
    for b in all_bars:
        dedup_bars[(b.entity_id, b.exchange, b.timestamp, b.adjustment_method)] = b
    dedup_actions: dict[tuple[UUID, str, date, str, str], Any] = {}
    for a in all_actions:
        dedup_actions[(a.entity_id, a.action_type, a.ex_date, a.source_provider, a.source_record_id)] = a

    bars_persisted = 0
    actions_persisted = 0
    try:
        for filing in to_persist_filings:
            upsert_filing(session, filing.model_dump())
        bars_persisted = len(dedup_bars)
        upsert_ohlcv_batch(session, [b.model_dump() for b in dedup_bars.values()])
        actions_persisted = len(dedup_actions)
        upsert_corporate_actions(session, [a.model_dump() for a in dedup_actions.values()])

        now_utc = datetime.now(UTC)
        for target, res in checkpoint_updates:
            prov_statuses = res.metadata.get("provider_statuses") or {res.provider: res.status}
            for prov_name, prov_status in prov_statuses.items():
                domain: DataDomain = "PRICES" if prov_name == "yfinance" else "FILINGS"
                prov_filings = [f for f in res.filings if f.source_provider == prov_name]
                last_dt = max(
                    (f.published_at_utc.date() for f in prov_filings),
                    default=(
                        max((b.trade_date for b in res.ohlcv_bars if not b.is_missing), default=None)
                        if domain == "PRICES"
                        else None
                    ),
                )
                prov_issues = [i for i in res.structured_issues if i.source_provider == prov_name]
                upsert_ingestion_checkpoint(
                    session,
                    {
                        "run_id": run_id,
                        "entity_id": target.entity_id,
                        "market": target.market,
                        "exchange": target.exchange,
                        "source_provider": prov_name,
                        "data_domain": domain,
                        "status": prov_status,
                        "failure_reason": prov_issues[0].failure_reason if prov_issues else None,
                        "last_cursor": max((f.source_record_id for f in prov_filings), default=None),
                        "last_source_date": last_dt,
                        "records_ingested": (len(res.ohlcv_bars) if domain == "PRICES" else len(prov_filings)),
                        "records_rejected": rejected_cnt if domain == "FILINGS" else 0,
                        "last_attempt_utc": now_utc,
                        "last_success_utc": now_utc if prov_status in ("OK", "PARTIAL") else None,
                        "details_json": {"ticker": target.ticker, "window": f"{start_date}..{end_date}"},
                    },
                )

        if alerts:
            record_dq_audits(
                session,
                [
                    {
                        "run_id": run_id,
                        "checked_at_utc": now_utc,
                        "exchange": None,
                        "domain": "FILINGS",
                        "check_name": f"daily_alert_{a.code.lower()}",
                        "severity": a.severity,
                        "status": "FAIL" if a.severity in ("ERROR", "CRITICAL") else "BLOCKED",
                        "details": {"message": a.message, **a.details},
                        "source_provider": a.provider or "daily_ingestion_pipeline",
                    }
                    for a in alerts[:100]
                ],
            )
        session.flush()
    except SQLAlchemyError as exc:
        alerts.append(
            DailyAlert(
                code="DATABASE_PERSISTENCE_FAILURE",
                severity="CRITICAL",
                message=f"Database persistence failed during daily workflow: {exc}",
            )
        )
        raise

    dq_report = DataQualityVerifier().run_db_verification(session, persist=True)
    if dq_report.failed > 0:
        for outcome in dq_report.outcomes:
            if outcome.status == "FAIL":
                dq_warnings.append(f"DQ FAIL [{outcome.domain}/{outcome.check_name}]: {outcome.details}")

    finished_at = datetime.now(UTC)
    run_status: WorkerStatus = "OK"
    if any(a.severity == "CRITICAL" for a in alerts) or metrics.entities_failed == metrics.entities_total > 0:
        run_status = "FAILED"
    elif alerts or metrics.entities_partial > 0 or metrics.entities_blocked > 0 or rejected_cnt > 0:
        run_status = "PARTIAL"

    metrics.finished_at_utc = finished_at
    metrics.duration_seconds = max(0.0, (finished_at - started_at).total_seconds())
    metrics.filings_fetched = len(all_filings)
    metrics.filings_persisted = inserted_cnt + updated_cnt
    metrics.filings_rejected = rejected_cnt
    metrics.ohlcv_bars_fetched = len(all_bars)
    metrics.ohlcv_bars_persisted = bars_persisted
    metrics.corporate_actions_fetched = len(all_actions)
    metrics.corporate_actions_persisted = actions_persisted

    finalize_ingestion_run(
        session,
        run_id,
        {
            "status": run_status,
            "finished_at_utc": finished_at,
            "entities_total": metrics.entities_total,
            "entities_succeeded": metrics.entities_succeeded,
            "entities_partial": metrics.entities_partial,
            "entities_blocked": metrics.entities_blocked,
            "entities_failed": metrics.entities_failed,
            "filings_ingested": len(all_filings),
            "ohlcv_bars_ingested": bars_persisted,
            "corporate_actions_ingested": actions_persisted,
            "metrics_json": {
                **metrics.model_dump(mode="json"),
                "daily_accounting": {
                    "retrieved": len(all_filings),
                    "inserted": inserted_cnt,
                    "updated": updated_cnt,
                    "duplicates_ignored": dup_ignored_cnt,
                    "rejected": rejected_cnt,
                },
            },
            "error_summary": "; ".join(a.message for a in alerts[:5]) if alerts else None,
        },
    )
    session.flush()

    summary = DailyIngestionSummary(
        run_id=run_id,
        run_date_utc=today_utc,
        started_at_utc=started_at,
        finished_at_utc=finished_at,
        duration_seconds=metrics.duration_seconds,
        status=run_status,
        universe_name=universe_name,
        checkpoint_window_start=start_date,
        checkpoint_window_end=end_date,
        lookback_overlap_days=overlap_days,
        records_retrieved=len(all_filings),
        records_inserted=inserted_cnt,
        records_updated=updated_cnt,
        duplicates_ignored=dup_ignored_cnt,
        records_rejected=rejected_cnt,
        ohlcv_bars_retrieved=len(all_bars),
        ohlcv_bars_persisted=bars_persisted,
        corporate_actions_persisted=actions_persisted,
        failed_providers=sorted(failed_providers_set),
        data_quality_warnings=dq_warnings[:100],
        alerts=alerts,
        pit_checks_passed=dq_report.passed,
        pit_checks_failed=dq_report.failed,
        pit_checks_blocked=dq_report.blocked,
        provider_breakdown=provider_stats,
    )
    json_path, md_path = _write_daily_reports(summary, report_dir)
    summary.report_json_path = str(json_path)
    summary.report_md_path = str(md_path)
    _write_daily_reports(summary, report_dir)
    return summary
