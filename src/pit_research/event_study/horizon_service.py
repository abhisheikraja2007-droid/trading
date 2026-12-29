from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal
from uuid import UUID, uuid5

from sqlalchemy import and_, select
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.orm import Session

from pit_research.calendars import ExchangeCalendarService
from pit_research.config import get_settings
from pit_research.db.models import (
    CorporateAction,
    Entity,
    EntityMetadataHistory,
    EodPrice,
    ExchangeCalendar,
    Filing,
    SecurityIdentifier,
)
from pit_research.db.repositories import upsert_corporate_actions, upsert_event_study_results, upsert_ohlcv_batch
from pit_research.db.temporal import ensure_utc
from pit_research.event_study.pillar5 import (
    BROAD_BENCHMARKS,
    CALCULATION_VERSION,
    IN_SECTOR_BENCHMARKS,
    STANDARD_HORIZONS,
    US_SECTOR_BENCHMARKS,
    BenchmarkSpec,
    CorporateActionWindowEvent,
    HorizonEventStudyEngine,
    HorizonStudyInput,
    HorizonStudyOutput,
    MetadataStateInterval,
    PriceBar,
    resolve_pit_benchmarks,
)
from pit_research.event_study.report import generate_analytical_validation_report
from pit_research.ingestion import RawPayloadStore, YahooFinancePriceProvider

BENCHMARK_NAMESPACE = UUID("31b0e112-8b3d-53e4-a217-7a1d84cc5501")


def _bench_uuid(key: str) -> UUID:
    return uuid5(BENCHMARK_NAMESPACE, key)


def _all_benchmark_specs() -> list[BenchmarkSpec]:
    by_id: dict[str, BenchmarkSpec] = {}
    for spec in list(BROAD_BENCHMARKS.values()) + list(US_SECTOR_BENCHMARKS.values()) + list(
        IN_SECTOR_BENCHMARKS.values()
    ):
        by_id[spec.benchmark_id] = spec
    return list(by_id.values())


def _extract_delisting_payout_from_ca(ca: CorporateAction) -> float | None:
    if ca.cash_amount is not None and ca.cash_amount > 0:
        return float(ca.cash_amount)
    meta = ca.metadata_json or {}
    val = meta.get("delisting_payout_price")
    if isinstance(val, (int, float)) and val > 0:
        return float(val)
    return None


class HorizonEventStudyService:
    """Orchestrates live benchmark loading, PiT horizon event study execution, and MariaDB persistence."""

    def __init__(self, engine: HorizonEventStudyEngine | None = None) -> None:
        self.engine = engine or HorizonEventStudyEngine()

    def ensure_benchmark_prices(
        self,
        session: Session,
        start_date: date,
        end_date: date,
        raw_payload_dir: Path | None = None,
    ) -> dict[str, UUID]:
        settings = get_settings()
        store = RawPayloadStore(raw_payload_dir or settings.raw_payload_dir)
        provider = YahooFinancePriceProvider(store, processing_version=settings.processing_version)
        now_utc = datetime.now(UTC)

        benchmark_entities: dict[str, UUID] = {}
        for spec in _all_benchmark_specs():
            existing_ident = (
                session.execute(
                    select(SecurityIdentifier.entity_id).where(
                        SecurityIdentifier.ticker == spec.benchmark_id,
                        SecurityIdentifier.exchange == spec.exchange,
                    )
                )
                .scalars()
                .first()
            )
            if existing_ident is not None:
                eid = existing_ident
            else:
                eid = _bench_uuid(f"bench:{spec.market}:{spec.benchmark_id}")
                ent_type = "ETF" if spec.market == "US" and spec.benchmark_kind == "SECTOR" else "INDEX"
                ent_stmt = mysql_insert(Entity).values(
                    entity_id=eid,
                    entity_type=ent_type,
                    primary_country=spec.market,
                    legal_name=spec.sector_name or f"{spec.market} Benchmark {spec.benchmark_id}",
                    country=spec.market,
                    sector=spec.sector_name or "Benchmark",
                    status="ACTIVE",
                    cik=None,
                    isin=None,
                    cin=None,
                    created_at_utc=now_utc,
                    updated_at=now_utc,
                    source_provider="yfinance",
                    source_record_id=f"BENCH:{spec.benchmark_id}",
                    retrieved_at_utc=now_utc,
                    raw_payload_ref=f"benchmark:{spec.yahoo_symbol}",
                    processing_version=settings.processing_version,
                )
                session.execute(
                    ent_stmt.on_duplicate_key_update(
                        updated_at=ent_stmt.inserted.updated_at,
                    )
                )
                ident_start = datetime(
                    spec.inception_date.year, spec.inception_date.month, spec.inception_date.day, tzinfo=UTC
                )
                id_stmt = mysql_insert(SecurityIdentifier).values(
                    identifier_id=_bench_uuid(f"ident:{spec.exchange}:{spec.benchmark_id}"),
                    entity_id=eid,
                    isin=None,
                    ticker=spec.benchmark_id,
                    cik=None,
                    exchange=spec.exchange,
                    valid_from=ident_start,
                    valid_to=None,
                    created_at=now_utc,
                    source_provider="yfinance",
                    source_record_id=f"BENCH:{spec.benchmark_id}",
                    raw_payload_ref=f"benchmark:{spec.yahoo_symbol}",
                    processing_version=settings.processing_version,
                    data_quality_status="VERIFIED",
                )
                session.execute(
                    id_stmt.on_duplicate_key_update(
                        ticker=id_stmt.inserted.ticker,
                    )
                )
            benchmark_entities[spec.benchmark_id] = eid

            existing_count = (
                session.execute(
                    select(EodPrice.trade_date).where(
                        EodPrice.entity_id == eid,
                        EodPrice.exchange == spec.exchange,
                        EodPrice.adjustment_method == "SPLIT_AND_DIVIDEND_TOTAL_RETURN",
                        EodPrice.trade_date >= start_date,
                        EodPrice.trade_date <= end_date,
                    )
                )
                .scalars()
                .all()
            )
            if len(existing_count) >= 200:
                continue

            currency = "USD" if spec.market == "US" else "INR"
            first_cal_date, last_cal_date = ExchangeCalendarService().get_calendar_bounds(spec.exchange)
            fetch_start = max(start_date, spec.inception_date, first_cal_date)
            fetch_end = min(end_date, now_utc.date(), last_cal_date)
            if fetch_end < fetch_start:
                continue
            bars, actions, _ = provider.fetch_daily_history(
                entity_id=eid,
                symbol=spec.yahoo_symbol,
                exchange=spec.exchange,
                currency=currency,
                start_date=fetch_start,
                end_date=fetch_end,
            )
            if bars:
                upsert_ohlcv_batch(session, [b.model_dump() for b in bars])
            if actions:
                upsert_corporate_actions(session, [a.model_dump() for a in actions])

        session.flush()
        return benchmark_entities

    def _load_price_bars(
        self,
        session: Session,
        entity_id: UUID,
        exchange: str,
        start_date: date,
        end_date: date,
    ) -> list[PriceBar]:
        rows = (
            session.execute(
                select(EodPrice)
                .where(
                    and_(
                        EodPrice.entity_id == entity_id,
                        EodPrice.exchange == exchange,
                        EodPrice.trade_date >= start_date,
                        EodPrice.trade_date <= end_date,
                    )
                )
                .order_by(EodPrice.trade_date.asc())
            )
            .scalars()
            .all()
        )
        raw_by_date: dict[date, EodPrice] = {}
        adj_by_date: dict[date, EodPrice] = {}
        for r in rows:
            if r.adjustment_method == "RAW_UNADJUSTED":
                raw_by_date[r.trade_date] = r
            elif r.adjustment_method == "SPLIT_AND_DIVIDEND_TOTAL_RETURN":
                adj_by_date[r.trade_date] = r

        all_dates = sorted(set(raw_by_date) | set(adj_by_date))
        bars: list[PriceBar] = []
        for d in all_dates:
            raw_r = raw_by_date.get(d)
            adj_r = adj_by_date.get(d)
            src = adj_r or raw_r
            assert src is not None
            is_miss = bool(src.is_missing or (raw_r is not None and adj_r is None and raw_r.is_missing))
            bars.append(
                PriceBar(
                    trade_date=d,
                    open=float(src.open) if src.open is not None else None,
                    close=float(src.close) if src.close is not None else None,
                    raw_close=float(raw_r.close) if raw_r is not None and raw_r.close is not None else None,
                    adjusted_close=(
                        float(adj_r.adjusted_close)
                        if adj_r is not None and adj_r.adjusted_close is not None
                        else (float(src.adjusted_close) if src.adjusted_close is not None else None)
                    ),
                    split_factor=float(src.split_factor) if src.split_factor is not None else None,
                    face_value=float(src.face_value) if src.face_value is not None else None,
                    adjustment_method=(
                        "SPLIT_AND_DIVIDEND_TOTAL_RETURN" if adj_r is not None else "RAW_UNADJUSTED"
                    ),
                    is_missing=is_miss,
                )
            )
        return bars

    def run_for_database_filings(
        self,
        session: Session,
        market: Literal["US", "IN"] | None = None,
        limit: int = 500,
        horizons: tuple[int, ...] = STANDARD_HORIZONS,
        calculation_version: str = CALCULATION_VERSION,
        sync_benchmarks: bool = True,
        report_dir: Path | None = None,
        max_event_date: date | None = None,
    ) -> list[HorizonStudyOutput]:
        stmt = select(Filing).order_by(Filing.published_at_utc.desc()).limit(limit)
        if market is not None:
            stmt = stmt.where(Filing.market == market)
        if max_event_date is not None:
            stmt = stmt.where(Filing.next_exec_session_date <= max_event_date)
        filings = list(session.execute(stmt).scalars().all())
        if not filings:
            return []

        min_price_date = min(f.next_exec_session_date for f in filings) - timedelta(days=10)
        horizon_end_date = max(f.next_exec_session_date for f in filings) + timedelta(days=max(horizons) * 2 + 20)
        if sync_benchmarks:
            bench_eids = self.ensure_benchmark_prices(session, min_price_date, horizon_end_date)
        else:
            bench_eids = {}
            for spec in _all_benchmark_specs():
                found = (
                    session.execute(
                        select(SecurityIdentifier.entity_id).where(
                            SecurityIdentifier.ticker == spec.benchmark_id,
                            SecurityIdentifier.exchange == spec.exchange,
                        )
                    )
                    .scalars()
                    .first()
                )
                if found is not None:
                    bench_eids[spec.benchmark_id] = found

        sessions_by_exch: dict[str, list[date]] = {}
        for exch in {f.exchange for f in filings}:
            cal_dates = (
                session.execute(
                    select(ExchangeCalendar.session_date)
                    .where(
                        and_(
                            ExchangeCalendar.exchange == exch,
                            ExchangeCalendar.is_trading_day.is_(True),
                            ExchangeCalendar.session_date >= min_price_date,
                            ExchangeCalendar.session_date <= horizon_end_date,
                        )
                    )
                    .order_by(ExchangeCalendar.session_date.asc())
                )
                .scalars()
                .all()
            )
            sessions_by_exch[exch] = list(cal_dates)

        bench_bars_cache: dict[str, list[PriceBar]] = {}
        for spec in _all_benchmark_specs():
            b_eid = bench_eids.get(spec.benchmark_id)
            if b_eid is not None:
                bench_bars_cache[spec.benchmark_id] = self._load_price_bars(
                    session, b_eid, spec.exchange, min_price_date, horizon_end_date
                )

        meta_cache: dict[UUID, list[MetadataStateInterval]] = {}
        ca_cache: dict[UUID, list[CorporateActionWindowEvent]] = {}
        stock_cache: dict[tuple[UUID, str], list[PriceBar]] = {}
        ident_cache: dict[UUID, list[SecurityIdentifier]] = {}

        outputs: list[HorizonStudyOutput] = []
        for f in filings:
            ent_id = f.entity_id
            if ent_id not in meta_cache:
                m_rows = (
                    session.execute(
                        select(EntityMetadataHistory)
                        .where(EntityMetadataHistory.entity_id == ent_id)
                        .order_by(EntityMetadataHistory.valid_from.asc())
                    )
                    .scalars()
                    .all()
                )
                meta_cache[ent_id] = [
                    MetadataStateInterval(
                        valid_from=ensure_utc(m.valid_from),
                        valid_to=ensure_utc(m.valid_to) if m.valid_to is not None else None,
                        listing_status=m.listing_status,
                        sector=m.sector,
                        industry=m.industry,
                        primary_exchange=m.primary_exchange,
                    )
                    for m in m_rows
                ]
            if ent_id not in ca_cache:
                c_rows = (
                    session.execute(
                        select(CorporateAction)
                        .where(CorporateAction.entity_id == ent_id)
                        .order_by(CorporateAction.ex_date.asc())
                    )
                    .scalars()
                    .all()
                )
                ca_cache[ent_id] = [
                    CorporateActionWindowEvent(
                        action_id=c.action_id,
                        action_type=c.action_type,
                        ex_date=c.ex_date,
                        effective_date=c.effective_at.date() if c.effective_at is not None else None,
                        announced_at=c.announced_at,
                        split_ratio=float(c.split_ratio) if c.split_ratio is not None else None,
                        cash_amount=float(c.cash_amount) if c.cash_amount is not None else None,
                        delisting_payout_price=_extract_delisting_payout_from_ca(c),
                        successor_entity_id=c.successor_entity_id,
                        adjustment_methodology=c.adjustment_methodology,
                        source_provider=c.source_provider,
                        metadata_json=c.metadata_json or {},
                    )
                    for c in c_rows
                ]
            if ent_id not in ident_cache:
                ident_cache[ent_id] = list(
                    session.execute(
                        select(SecurityIdentifier).where(SecurityIdentifier.entity_id == ent_id)
                    )
                    .scalars()
                    .all()
                )

            price_exch = f.exchange
            if (ent_id, price_exch) not in stock_cache:
                loaded = self._load_price_bars(session, ent_id, price_exch, min_price_date, horizon_end_date)
                if not loaded and f.market == "IN":
                    fallback_exch = "XNSE" if price_exch == "XBOM" else "XBOM"
                    alt_bars = self._load_price_bars(session, ent_id, fallback_exch, min_price_date, horizon_end_date)
                    if alt_bars:
                        loaded = alt_bars
                        price_exch = fallback_exch
                stock_cache[(ent_id, f.exchange)] = loaded

            pub_utc = ensure_utc(f.published_at_utc)
            ident = next(
                (
                    i
                    for i in ident_cache[ent_id]
                    if i.exchange == f.exchange
                    and ensure_utc(i.valid_from) <= pub_utc
                    and (i.valid_to is None or pub_utc < ensure_utc(i.valid_to))
                ),
                None,
            )
            ticker = ident.ticker if ident is not None and ident.ticker else str(ent_id)[:8]

            mkt_key: Literal["US", "IN"] = "US" if f.market == "US" else "IN"
            broad_spec, sec_spec, _ = resolve_pit_benchmarks(
                mkt_key, meta_cache[ent_id], pub_utc, f.next_exec_session_date
            )
            mkt_bars = bench_bars_cache.get(broad_spec.benchmark_id, [])
            sec_bars = bench_bars_cache.get(sec_spec.benchmark_id, []) if sec_spec is not None else []

            inp = HorizonStudyInput(
                event_id=f.filing_id,
                entity_id=ent_id,
                ticker=ticker,
                market=mkt_key,
                exchange=f.exchange,
                published_at_utc=pub_utc,
                next_exec_session_open_utc=ensure_utc(f.next_exec_session_open_utc),
                event_date=f.next_exec_session_date,
                benchmark_id=broad_spec.benchmark_id,
                sector_benchmark_id=sec_spec.benchmark_id if sec_spec is not None else None,
                stock_bars=stock_cache[(ent_id, f.exchange)],
                market_benchmark_bars=mkt_bars,
                sector_benchmark_bars=sec_bars,
                session_dates=sessions_by_exch.get(f.exchange, []),
                metadata_intervals=meta_cache[ent_id],
                corporate_actions=ca_cache[ent_id],
                horizons=horizons,
                calculation_version=calculation_version,
            )
            event_outputs = self.engine.evaluate_event(inp)
            for o in event_outputs:
                if price_exch != f.exchange:
                    o.data_quality_flags["price_exchange_resolved"] = price_exch
            outputs.extend(event_outputs)

        def _to_dec(val: float | None) -> Decimal | None:
            if val is None:
                return None
            return Decimal(f"{val:.8f}")

        db_rows: list[dict[str, Any]] = [
            {
                "result_id": o.result_id,
                "event_id": o.event_id,
                "entity_id": o.entity_id,
                "exchange": o.exchange,
                "event_anchor_utc": o.event_anchor_utc,
                "benchmark_id": o.benchmark_id,
                "sector_benchmark_id": o.sector_benchmark_id,
                "horizon_days": o.horizon_days,
                "market_adjusted_ar": _to_dec(o.market_adjusted_ar),
                "sector_adjusted_ar": _to_dec(o.sector_adjusted_ar),
                "market_car": _to_dec(o.market_car),
                "sector_car": _to_dec(o.sector_car),
                "market_bhar": _to_dec(o.market_bhar),
                "sector_bhar": _to_dec(o.sector_bhar),
                "delisted_in_window": o.delisted_in_window,
                "suspended_in_window": o.suspended_in_window,
                "missing_price_data": o.missing_price_data,
                "missing_benchmark_data": o.missing_benchmark_data,
                "corporate_action_in_window": o.corporate_action_in_window,
                "result_status": o.result_status,
                "data_quality_flags": o.data_quality_flags,
                "calculation_version": o.calculation_version,
                "calculated_at": o.calculated_at,
            }
            for o in outputs
        ]
        upsert_event_study_results(session, db_rows)
        session.flush()

        if report_dir is not None:
            generate_analytical_validation_report(outputs, report_dir)

        return outputs
