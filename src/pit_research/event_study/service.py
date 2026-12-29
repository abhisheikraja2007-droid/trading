from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

from sqlalchemy import and_, or_, select
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.orm import Session

from pit_research.db.models import (
    EventStudyObservation,
    EventStudyRun,
    Filing,
    OhlcvDaily,
    SecurityIdentifier,
)
from pit_research.event_study.calculator import EventStudyCalculator
from pit_research.event_study.models import (
    EventInput,
    EventStudyConfig,
    EventStudyResult,
    PricePoint,
)


class EventStudyService:
    def __init__(self, calculator: EventStudyCalculator | None = None) -> None:
        self.calculator = calculator or EventStudyCalculator()

    def load_events_from_db(
        self,
        session: Session,
        config: EventStudyConfig,
        filing_types: list[str] | None = None,
    ) -> list[EventInput]:
        bench_stmt = (
            select(OhlcvDaily)
            .where(
                and_(
                    OhlcvDaily.entity_id == config.benchmark_entity_id,
                    OhlcvDaily.adjustment_methodology == "SPLIT_AND_DIVIDEND_TOTAL_RETURN",
                    OhlcvDaily.is_missing.is_(False),
                )
            )
            .order_by(OhlcvDaily.trade_date.asc())
        )
        bench_rows = session.execute(bench_stmt).scalars().all()
        if not bench_rows:
            bench_rows = (
                session.execute(
                    select(OhlcvDaily)
                    .where(
                        and_(
                            OhlcvDaily.entity_id == config.benchmark_entity_id,
                            OhlcvDaily.adjustment_methodology == "RAW_UNADJUSTED",
                            OhlcvDaily.is_missing.is_(False),
                        )
                    )
                    .order_by(OhlcvDaily.trade_date.asc())
                )
                .scalars()
                .all()
            )
        bench_prices = [
            PricePoint(
                trade_date=r.trade_date,
                open=float(r.open) if r.open is not None else None,
                close=float(r.close) if r.close is not None else None,
            )
            for r in bench_rows
        ]

        filing_conds = [Filing.market == config.market]
        if filing_types:
            filing_conds.append(Filing.filing_type.in_(filing_types))
        filings = session.execute(select(Filing).where(and_(*filing_conds))).scalars().all()

        events: list[EventInput] = []
        for f in filings:
            ident = session.execute(
                select(SecurityIdentifier).where(
                    and_(
                        SecurityIdentifier.entity_id == f.entity_id,
                        SecurityIdentifier.exchange == f.exchange,
                        SecurityIdentifier.valid_from <= f.published_at_utc,
                        or_(
                            SecurityIdentifier.valid_to.is_(None),
                            f.published_at_utc < SecurityIdentifier.valid_to,
                        ),
                    )
                )
            ).scalar_one_or_none()
            symbol = ident.id_value if ident is not None else str(f.entity_id)[:8]

            min_date = f.next_exec_session_date - timedelta(days=abs(config.estimation_start) * 2 + 40)
            max_date = f.next_exec_session_date + timedelta(days=abs(config.event_end) * 2 + 20)
            price_rows = (
                session.execute(
                    select(OhlcvDaily)
                    .where(
                        and_(
                            OhlcvDaily.entity_id == f.entity_id,
                            OhlcvDaily.exchange == f.exchange,
                            OhlcvDaily.adjustment_methodology == "SPLIT_AND_DIVIDEND_TOTAL_RETURN",
                            OhlcvDaily.is_missing.is_(False),
                            OhlcvDaily.trade_date >= min_date,
                            OhlcvDaily.trade_date <= max_date,
                        )
                    )
                    .order_by(OhlcvDaily.trade_date.asc())
                )
                .scalars()
                .all()
            )
            stock_prices = [
                PricePoint(
                    trade_date=r.trade_date,
                    open=float(r.open) if r.open is not None else None,
                    close=float(r.close) if r.close is not None else None,
                )
                for r in price_rows
            ]
            events.append(
                EventInput(
                    filing_id=f.filing_id,
                    entity_id=f.entity_id,
                    symbol=symbol,
                    exchange=f.exchange,
                    filing_type=f.filing_type,
                    published_at_utc=f.published_at_utc,
                    next_exec_session_open_utc=f.next_exec_session_open_utc,
                    event_date=f.next_exec_session_date,
                    stock_prices=stock_prices,
                    benchmark_prices=bench_prices,
                )
            )
        return events

    def execute_and_persist(
        self,
        session: Session,
        config: EventStudyConfig,
        filing_types: list[str] | None = None,
    ) -> EventStudyResult:
        events = self.load_events_from_db(session, config, filing_types=filing_types)
        result = self.calculator.run(config, events)
        self.persist_result(session, result)
        return result

    def persist_result(self, session: Session, result: EventStudyResult) -> UUID:
        run_row = EventStudyRun(
            run_id=result.run_id,
            name=result.config.name,
            market=result.config.market,
            benchmark_entity_id=result.config.benchmark_entity_id,
            model_type=result.config.model_type,
            return_type=result.config.return_type,
            estimation_start=result.config.estimation_start,
            estimation_end=result.config.estimation_end,
            event_start=result.config.event_start,
            event_end=result.config.event_end,
            created_at_utc=datetime.now(UTC),
            parameters=result.config.model_dump(mode="json"),
            summary_stats={
                "summary": result.summary_stats,
                "daily_aggregates": [d.model_dump(mode="json") for d in result.daily_aggregates],
                "skipped_events": [s.model_dump(mode="json") for s in result.skipped_events],
            },
            status="COMPLETED",
        )
        session.add(run_row)
        session.flush()

        if result.observations:
            obs_payload = [
                {
                    "obs_id": uuid4(),
                    "run_id": result.run_id,
                    "filing_id": o.filing_id,
                    "entity_id": o.entity_id,
                    "event_date": o.event_date,
                    "next_exec_session_open_utc": o.next_exec_session_open_utc,
                    "rel_day": o.rel_day,
                    "trade_date": o.trade_date,
                    "stock_return": o.stock_return,
                    "benchmark_return": o.benchmark_return,
                    "expected_return": o.expected_return,
                    "abnormal_return": o.abnormal_return,
                    "cumulative_abnormal_return": o.cumulative_abnormal_return,
                    "buy_and_hold_abnormal_return": o.buy_and_hold_abnormal_return,
                    "alpha": o.alpha,
                    "beta": o.beta,
                    "estimation_obs_count": o.estimation_obs_count,
                    "data_quality_status": o.data_quality_status,
                }
                for o in result.observations
            ]
            for offset in range(0, len(obs_payload), 500):
                chunk = obs_payload[offset : offset + 500]
                obs_stmt = mysql_insert(EventStudyObservation).values(chunk)
                session.execute(
                    obs_stmt.on_duplicate_key_update(
                        data_quality_status=obs_stmt.inserted.data_quality_status,
                    )
                )
        return result.run_id
