import copy
import hashlib
import json
import os
from collections.abc import Generator
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4
from zoneinfo import ZoneInfo

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import and_, func, select, text
from sqlalchemy import inspect as sa_inspect
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session

from pit_research.calendars import (
    ExchangeCalendarService,
    map_to_next_exec_session,
    persist_execution_mapping,
)
from pit_research.cli import run_india_ingestion_pipeline, run_us_ingestion_pipeline
from pit_research.config import get_settings
from pit_research.db.engine import create_db_engine
from pit_research.db.models import (
    CorporateAction,
    DataQualityAudit,
    Entity,
    EodPrice,
    ExchangeCalendar,
    ExecutionMappingAudit,
    Filing,
    IngestionCheckpoint,
    IngestionRun,
    SecurityIdentifier,
    UniverseMembership,
)
from pit_research.db.repositories import (
    get_entity_metadata_as_of,
    resolve_identifier_as_of,
    upsert_corporate_actions,
    upsert_filing,
    upsert_ohlcv_batch,
)
from pit_research.ingestion import (
    VALID_FAILURE_REASONS,
    BseIndiaAdapter,
    DalalOsProviderAdapter,
    DataQualityVerifier,
    EntityTarget,
    IngestionMetrics,
    NseIndiaAdapter,
    RawPayloadStore,
    SecEdgarWorker,
    YahooFinancePriceProvider,
)
from pit_research.ingestion.india_market import parse_indian_timestamp
from pit_research.universe import (
    SANDBOX_48_UNIVERSE_NAME,
    UniverseBundle,
    discover_sandbox_universe_48,
    load_universe_bundle,
    validate_universe_in_db,
)

NY_TZ = ZoneInfo("America/New_York")
IST_TZ = ZoneInfo("Asia/Kolkata")
AUDIT_WINDOW_START = date(2026, 11, 1)
AUDIT_WINDOW_END = date(2026, 12, 28)


@dataclass(frozen=True)
class DbSnapshot:
    filings_total: int
    filings_by_market_provider: dict[tuple[str, str], int]
    filings_by_id: dict[UUID, tuple[str, str, str | None, datetime, datetime, str]]
    accession_keys: set[tuple[str, str]]
    source_record_keys: set[tuple[str, str]]
    eod_prices_total: int
    eod_price_values: dict[
        tuple[UUID, str, datetime, str],
        tuple[date, Decimal | None, Decimal | None, Decimal | None, Decimal | None, int | None, bool],
    ]
    corporate_actions_total: int
    corporate_action_keys: set[tuple[UUID, str, date, str, str]]
    checkpoints_total: int
    checkpoint_keys: set[tuple[UUID, str, str, str]]
    duplicate_counts: dict[str, int]


@dataclass
class PitAuditContext:
    engine: Engine
    session: Session
    raw_dir: Path
    bundle: UniverseBundle
    us_metrics_run1: IngestionMetrics
    in_metrics_run1: IngestionMetrics
    us_metrics_run2: IngestionMetrics
    in_metrics_run2: IngestionMetrics
    snapshot_run1: DbSnapshot
    snapshot_run2: DbSnapshot


def _get_test_db_url() -> str:
    env_url = os.environ.get("TEST_DATABASE_URL")
    if env_url:
        url = env_url
    else:
        settings = get_settings()
        url = settings.test_database_url or ""
    if not url:
        pytest.skip("TEST_DATABASE_URL not configured for pit_research_test.")
    if "pit_research_test" not in url:
        pytest.skip(f"Refusing to run destructive PiT audit against non-test DB: {url}")
    return url


def _reset_test_db_tables(engine: Engine) -> None:
    with engine.begin() as conn:
        tables = set(sa_inspect(conn).get_table_names())
        conn.execute(text("SET FOREIGN_KEY_CHECKS = 0"))
        for tbl in (
            "event_study_results",
            "event_study_observations",
            "event_study_runs",
            "execution_mapping_audit",
            "data_quality_audit",
            "ingestion_checkpoints",
            "ingestion_runs",
            "filings",
            "eod_prices",
            "universe_membership",
            "corporate_actions",
            "security_identifiers",
            "entity_metadata_history",
            "entities",
        ):
            if tbl in tables:
                conn.execute(text(f"DELETE FROM {tbl}"))
        conn.execute(text("SET FOREIGN_KEY_CHECKS = 1"))


def _ensure_test_db_head(test_url: str) -> None:
    prev_db = os.environ.get("DATABASE_URL")
    os.environ["DATABASE_URL"] = test_url
    get_settings.cache_clear()
    try:
        cfg = Config("alembic.ini")
        command.upgrade(cfg, "head")
    finally:
        if prev_db is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = prev_db
        get_settings.cache_clear()


def _capture_db_snapshot(engine: Engine) -> DbSnapshot:
    with Session(engine) as session:
        filing_rows = session.execute(select(Filing)).scalars().all()
        filings_by_market_provider: dict[tuple[str, str], int] = {}
        filings_by_id: dict[UUID, tuple[str, str, str | None, datetime, datetime, str]] = {}
        accession_keys: set[tuple[str, str]] = set()
        source_record_keys: set[tuple[str, str]] = set()
        for f in filing_rows:
            mp_key = (f.market, f.source_provider)
            filings_by_market_provider[mp_key] = filings_by_market_provider.get(mp_key, 0) + 1
            filings_by_id[f.filing_id] = (
                f.source_provider,
                f.source_record_id,
                f.accession_number,
                f.published_at_utc,
                f.next_exec_session_open_utc,
                f.payload_sha256,
            )
            source_record_keys.add((f.source_provider, f.source_record_id))
            if f.accession_number is not None:
                accession_keys.add((f.source_provider, f.accession_number))

        eod_rows = session.execute(select(EodPrice)).scalars().all()
        eod_price_values = {
            (p.entity_id, p.exchange, p.timestamp, p.adjustment_method): (
                p.trade_date,
                p.open,
                p.high,
                p.low,
                p.close,
                p.volume,
                p.is_missing,
            )
            for p in eod_rows
        }

        ca_rows = session.execute(select(CorporateAction)).scalars().all()
        ca_keys = {(c.entity_id, c.action_type, c.ex_date, c.source_provider, c.source_record_id) for c in ca_rows}

        ckpt_rows = session.execute(select(IngestionCheckpoint)).scalars().all()
        ckpt_keys = {(c.entity_id, c.exchange, c.source_provider, c.data_domain) for c in ckpt_rows}

        dup_filing_src = len(
            session.execute(
                select(Filing.source_provider, Filing.source_record_id)
                .group_by(Filing.source_provider, Filing.source_record_id)
                .having(func.count(Filing.filing_id) > 1)
            ).all()
        )
        dup_filing_acc = len(
            session.execute(
                select(Filing.source_provider, Filing.accession_number)
                .where(Filing.accession_number.is_not(None))
                .group_by(Filing.source_provider, Filing.accession_number)
                .having(func.count(Filing.filing_id) > 1)
            ).all()
        )
        dup_eod = len(
            session.execute(
                select(EodPrice.entity_id, EodPrice.exchange, EodPrice.timestamp, EodPrice.adjustment_method)
                .group_by(EodPrice.entity_id, EodPrice.exchange, EodPrice.timestamp, EodPrice.adjustment_method)
                .having(func.count(EodPrice.trade_date) > 1)
            ).all()
        )
        dup_ca = len(
            session.execute(
                select(
                    CorporateAction.entity_id,
                    CorporateAction.action_type,
                    CorporateAction.ex_date,
                    CorporateAction.source_provider,
                    CorporateAction.source_record_id,
                )
                .group_by(
                    CorporateAction.entity_id,
                    CorporateAction.action_type,
                    CorporateAction.ex_date,
                    CorporateAction.source_provider,
                    CorporateAction.source_record_id,
                )
                .having(func.count(CorporateAction.action_id) > 1)
            ).all()
        )
        dup_ckpt = len(
            session.execute(
                select(
                    IngestionCheckpoint.entity_id,
                    IngestionCheckpoint.exchange,
                    IngestionCheckpoint.source_provider,
                    IngestionCheckpoint.data_domain,
                )
                .group_by(
                    IngestionCheckpoint.entity_id,
                    IngestionCheckpoint.exchange,
                    IngestionCheckpoint.source_provider,
                    IngestionCheckpoint.data_domain,
                )
                .having(func.count(IngestionCheckpoint.checkpoint_id) > 1)
            ).all()
        )

        return DbSnapshot(
            filings_total=len(filing_rows),
            filings_by_market_provider=filings_by_market_provider,
            filings_by_id=filings_by_id,
            accession_keys=accession_keys,
            source_record_keys=source_record_keys,
            eod_prices_total=len(eod_rows),
            eod_price_values=eod_price_values,
            corporate_actions_total=len(ca_rows),
            corporate_action_keys=ca_keys,
            checkpoints_total=len(ckpt_rows),
            checkpoint_keys=ckpt_keys,
            duplicate_counts={
                "filings_source_record": dup_filing_src,
                "filings_accession": dup_filing_acc,
                "eod_prices": dup_eod,
                "corporate_actions": dup_ca,
                "ingestion_checkpoints": dup_ckpt,
            },
        )


@pytest.fixture(scope="module")
def pit_test_context(tmp_path_factory: pytest.TempPathFactory) -> Generator[PitAuditContext, None, None]:
    test_url = _get_test_db_url()
    engine = create_db_engine(test_url)
    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
    except Exception as exc:
        pytest.skip(f"MariaDB test database unreachable: {exc}")

    _ensure_test_db_head(test_url)
    _reset_test_db_tables(engine)

    raw_dir = tmp_path_factory.mktemp("pit_integrity_raw")
    prev_raw_dir = os.environ.get("RAW_PAYLOAD_DIR")
    prev_db_url = os.environ.get("DATABASE_URL")
    os.environ["RAW_PAYLOAD_DIR"] = str(raw_dir)
    os.environ["DATABASE_URL"] = test_url
    get_settings.cache_clear()

    session = Session(bind=engine)
    try:
        settings = get_settings()
        cal = ExchangeCalendarService()
        for exch in ("XNYS", "XNAS", "XNSE", "XBOM"):
            cal.sync_to_db(session, exch, date(2020, 1, 1), date(2026, 12, 31))
        session.commit()

        bundle = discover_sandbox_universe_48(
            universe_name=SANDBOX_48_UNIVERSE_NAME,
            raw_payload_dir=raw_dir / "universe",
            sec_user_agent=settings.sec_user_agent,
        )
        load_universe_bundle(session, bundle, processing_version=settings.processing_version)
        session.commit()

        us_m1, _ = run_us_ingestion_pipeline(
            session=session,
            universe_name=SANDBOX_48_UNIVERSE_NAME,
            start_date_override=AUDIT_WINDOW_START,
            end_date_override=AUDIT_WINDOW_END,
        )
        session.commit()
        in_m1, _ = run_india_ingestion_pipeline(
            session=session,
            universe_name=SANDBOX_48_UNIVERSE_NAME,
            start_date_override=AUDIT_WINDOW_START,
            end_date_override=AUDIT_WINDOW_END,
        )
        session.commit()
        snap1 = _capture_db_snapshot(engine)

        us_m2, _ = run_us_ingestion_pipeline(
            session=session,
            universe_name=SANDBOX_48_UNIVERSE_NAME,
            start_date_override=AUDIT_WINDOW_START,
            end_date_override=AUDIT_WINDOW_END,
        )
        session.commit()
        in_m2, _ = run_india_ingestion_pipeline(
            session=session,
            universe_name=SANDBOX_48_UNIVERSE_NAME,
            start_date_override=AUDIT_WINDOW_START,
            end_date_override=AUDIT_WINDOW_END,
        )
        session.commit()
        snap2 = _capture_db_snapshot(engine)

        yield PitAuditContext(
            engine=engine,
            session=session,
            raw_dir=raw_dir,
            bundle=bundle,
            us_metrics_run1=us_m1,
            in_metrics_run1=in_m1,
            us_metrics_run2=us_m2,
            in_metrics_run2=in_m2,
            snapshot_run1=snap1,
            snapshot_run2=snap2,
        )
    finally:
        session.rollback()
        session.close()
        engine.dispose()
        if prev_raw_dir is None:
            os.environ.pop("RAW_PAYLOAD_DIR", None)
        else:
            os.environ["RAW_PAYLOAD_DIR"] = prev_raw_dir
        if prev_db_url is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = prev_db_url
        get_settings.cache_clear()


@pytest.mark.integration
@pytest.mark.network
def test_gate_a_timestamp_validation_us_and_india(pit_test_context: PitAuditContext) -> None:
    session = pit_test_context.session
    filings = session.execute(select(Filing)).scalars().all()
    us_filings = [f for f in filings if f.market == "US"]
    in_filings = [f for f in filings if f.market == "IN"]
    assert len(us_filings) >= 20
    assert len(in_filings) >= 20
    assert any(f.source_provider == "nse_india" for f in in_filings)
    assert any(f.source_provider == "bse_india" for f in in_filings)

    cal_rows = session.execute(select(ExchangeCalendar)).scalars().all()
    cal_by_key: dict[tuple[str, date], list[ExchangeCalendar]] = {}
    for row in cal_rows:
        cal_by_key.setdefault((row.exchange, row.session_date), []).append(row)

    for f in filings:
        for dt_val in (f.source_published_at, f.published_at_utc, f.next_exec_session_open_utc, f.retrieved_at):
            assert dt_val.tzinfo is not None
            assert dt_val.utcoffset() == timedelta(0)

        assert f.published_at_utc <= f.next_exec_session_open_utc
        matching_sessions = [
            s for s in cal_by_key.get((f.exchange, f.next_exec_session_date), []) if s.is_trading_day
        ]
        assert len(matching_sessions) == 1
        cal_sess = matching_sessions[0]
        assert f.next_exec_session_open_utc == cal_sess.session_open_utc

        if f.published_at_utc == f.next_exec_session_open_utc:
            assert f.published_at_utc == cal_sess.session_open_utc
            strict_map = map_to_next_exec_session(
                f.exchange,
                f.published_at_utc,
                db_session=session,
                strict_after_open=True,
            )
            assert strict_map.next_exec_session_open_utc > f.published_at_utc

        if f.market == "IN":
            assert f.source_timezone == "Asia/Kolkata"
            assert isinstance(f.document_metadata, dict)
            ist_str = str(f.document_metadata.get("source_published_at_ist") or "")
            assert ist_str.endswith("+05:30")
            parsed_ist = datetime.fromisoformat(ist_str)
            assert parsed_ist.utcoffset() == timedelta(hours=5, minutes=30)
            assert parsed_ist.astimezone(UTC) == f.published_at_utc
        else:
            assert f.source_timezone == "America/New_York"

    est_open = datetime(2025, 1, 15, 9, 30, 0, tzinfo=NY_TZ).astimezone(UTC)
    assert est_open == datetime(2025, 1, 15, 14, 30, 0, tzinfo=UTC)
    assert map_to_next_exec_session("XNAS", est_open, db_session=session).next_exec_session_open_utc == est_open
    est_strict = map_to_next_exec_session("XNAS", est_open, db_session=session, strict_after_open=True)
    assert est_strict.next_exec_session_open_utc == datetime(2025, 1, 16, 14, 30, 0, tzinfo=UTC)
    assert (
        map_to_next_exec_session("XNAS", est_open + timedelta(seconds=1), db_session=session).next_exec_session_open_utc
        == datetime(2025, 1, 16, 14, 30, 0, tzinfo=UTC)
    )

    edt_open = datetime(2025, 6, 16, 9, 30, 0, tzinfo=NY_TZ).astimezone(UTC)
    assert edt_open == datetime(2025, 6, 16, 13, 30, 0, tzinfo=UTC)
    assert map_to_next_exec_session("XNYS", edt_open, db_session=session).next_exec_session_open_utc == edt_open
    assert (
        map_to_next_exec_session("XNYS", edt_open + timedelta(seconds=1), db_session=session).next_exec_session_open_utc
        == datetime(2025, 6, 17, 13, 30, 0, tzinfo=UTC)
    )

    ist_open = datetime(2025, 2, 3, 9, 15, 0, tzinfo=IST_TZ).astimezone(UTC)
    assert ist_open == datetime(2025, 2, 3, 3, 45, 0, tzinfo=UTC)
    assert map_to_next_exec_session("XNSE", ist_open, db_session=session).next_exec_session_open_utc == ist_open
    ist_strict = map_to_next_exec_session("XBOM", ist_open, db_session=session, strict_after_open=True)
    assert ist_strict.next_exec_session_open_utc == datetime(2025, 2, 4, 3, 45, 0, tzinfo=UTC)

    store = RawPayloadStore(pit_test_context.raw_dir / "gate_a_dst")
    sec_worker = SecEdgarWorker(
        user_agent=get_settings().sec_user_agent,
        payload_store=store,
        db_session=session,
    )
    aapl_res = sec_worker.fetch_filings(
        EntityTarget(entity_id=uuid4(), market="US", exchange="XNAS", ticker="AAPL", cik="0000320193"),
        start_date=date(2025, 1, 1),
        end_date=date(2025, 12, 31),
        target_forms={"10-K", "10-Q", "8-K", "4", "DEF 14A"},
    )
    assert aapl_res.status in ("OK", "PARTIAL")
    est_filings = [
        f for f in aapl_res.filings if f.published_at_utc.astimezone(NY_TZ).utcoffset() == timedelta(hours=-5)
    ]
    edt_filings = [
        f for f in aapl_res.filings if f.published_at_utc.astimezone(NY_TZ).utcoffset() == timedelta(hours=-4)
    ]
    assert len(est_filings) >= 1
    assert len(edt_filings) >= 1
    for est_f in est_filings:
        assert est_f.published_at_utc <= est_f.next_exec_session_open_utc
        assert est_f.next_exec_session_open_utc.astimezone(NY_TZ).time() == time(9, 30)
        assert est_f.next_exec_session_open_utc.utcoffset() == timedelta(0)
        if est_f.next_exec_session_open_utc.astimezone(NY_TZ).utcoffset() == timedelta(hours=-5):
            assert est_f.next_exec_session_open_utc.time() == time(14, 30)
    for edt_f in edt_filings:
        assert edt_f.published_at_utc <= edt_f.next_exec_session_open_utc
        assert edt_f.next_exec_session_open_utc.astimezone(NY_TZ).time() == time(9, 30)
        if edt_f.next_exec_session_open_utc.astimezone(NY_TZ).utcoffset() == timedelta(hours=-4):
            assert edt_f.next_exec_session_open_utc.time() == time(13, 30)


@pytest.mark.integration
@pytest.mark.network
def test_gate_b_lookahead_bias_detection(pit_test_context: PitAuditContext) -> None:
    session = pit_test_context.session
    filings = session.execute(select(Filing)).scalars().all()
    assert len(filings) > 0

    raw_json_cache: dict[str, Any] = {}
    periodic_forms = {"10-K", "10-K/A", "10-Q", "10-Q/A"}
    periodic_checked = 0

    for f in filings:
        assert f.published_at_utc < f.retrieved_at
        if f.filing_type in periodic_forms and f.reporting_period_end is not None:
            assert f.published_at_utc.date() > f.reporting_period_end
            periodic_checked += 1
        raw_path = Path(f.raw_payload_reference)
        assert raw_path.exists()
        if f.raw_payload_reference not in raw_json_cache:
            raw_bytes = raw_path.read_bytes()
            assert hashlib.sha256(raw_bytes).hexdigest() == f.payload_sha256
            raw_json_cache[f.raw_payload_reference] = json.loads(raw_bytes.decode("utf-8"))

    assert periodic_checked >= 1

    us_filings = [f for f in filings if f.source_provider == "sec_edgar"]
    for uf in us_filings:
        us_raw_obj = raw_json_cache[uf.raw_payload_reference]
        col = us_raw_obj["filings"]["recent"] if "filings" in us_raw_obj else us_raw_obj
        acc_idx = col["accessionNumber"].index(uf.accession_number)
        raw_acc_dt = col["acceptanceDateTime"][acc_idx]
        assert datetime.fromisoformat(raw_acc_dt.replace("Z", "+00:00")) == uf.published_at_utc

    us_sample = us_filings[0]
    us_raw = raw_json_cache[us_sample.raw_payload_reference]

    nse_sample = next(f for f in filings if f.source_provider == "nse_india")
    assert isinstance(nse_sample.document_metadata, dict)
    nse_raw_rows = raw_json_cache[nse_sample.raw_payload_reference]
    assert len(nse_raw_rows) >= 1
    nse_ist_dt = datetime.fromisoformat(str(nse_sample.document_metadata["source_published_at_ist"]))
    assert nse_ist_dt.astimezone(UTC) == nse_sample.published_at_utc
    nse_seq_id = nse_sample.source_record_id.split(":", 1)[1]
    matched_nse_raw = next((r for r in nse_raw_rows if str(r.get("seq_id") or "") == nse_seq_id), None)
    if matched_nse_raw is not None:
        raw_nse_ts = (
            parse_indian_timestamp(matched_nse_raw.get("exchdisstime"))
            or parse_indian_timestamp(matched_nse_raw.get("an_dt"))
            or parse_indian_timestamp(matched_nse_raw.get("sort_date"))
        )
        assert raw_nse_ts is not None and raw_nse_ts[1] == nse_sample.published_at_utc

    bse_sample = next(f for f in filings if f.source_provider == "bse_india")
    assert isinstance(bse_sample.document_metadata, dict)
    bse_raw_payload = raw_json_cache[bse_sample.raw_payload_reference]
    assert isinstance(bse_raw_payload.get("Table"), list)
    bse_ist_dt = datetime.fromisoformat(str(bse_sample.document_metadata["source_published_at_ist"]))
    assert bse_ist_dt.astimezone(UTC) == bse_sample.published_at_utc
    bse_news_id = bse_sample.source_record_id.split(":", 1)[1]
    matched_bse_raw = next(
        (r for r in bse_raw_payload["Table"] if str(r.get("NEWSID") or "").strip() == bse_news_id),
        None,
    )
    if matched_bse_raw is not None:
        raw_bse_ts = (
            parse_indian_timestamp(matched_bse_raw.get("DissemDT"))
            or parse_indian_timestamp(matched_bse_raw.get("NEWS_DT"))
            or parse_indian_timestamp(matched_bse_raw.get("DT_TM"))
            or parse_indian_timestamp(matched_bse_raw.get("News_submission_dt"))
        )
        assert raw_bse_ts is not None and raw_bse_ts[1] == bse_sample.published_at_utc

    store = RawPayloadStore(pit_test_context.raw_dir / "gate_b_mutation")
    sec_worker = SecEdgarWorker(user_agent=get_settings().sec_user_agent, payload_store=store)
    mutated_sec = copy.deepcopy(us_raw)
    ten_k_idx = next((i for i, form in enumerate(mutated_sec["filings"]["recent"]["form"]) if form == "10-K"), 0)
    mutated_sec["filings"]["recent"]["acceptanceDateTime"][ten_k_idx] = ""
    sec_ref, sec_sha = store.save_json("sec_edgar", "gate_b_sec_mutated", mutated_sec)
    sec_parsed, sec_issues, sec_rej, _ = sec_worker.parse_submissions_with_diagnostics(
        payload=mutated_sec,
        entity_id=us_sample.entity_id,
        exchange=us_sample.exchange,
        cik=str((us_sample.document_metadata or {}).get("cik") or "0000320193"),
        raw_payload_ref=sec_ref,
        payload_sha256=sec_sha,
    )
    assert sec_rej >= 1
    assert any(i.failure_reason == "PARSING_FAILURE" for i in sec_issues)
    assert all(f.accession_number != mutated_sec["filings"]["recent"]["accessionNumber"][ten_k_idx] for f in sec_parsed)

    nse_adapter = NseIndiaAdapter(payload_store=store)
    corrupt_nse = [{**nse_raw_rows[0], "exchdisstime": "", "an_dt": None, "sort_date": "-"}]
    nse_parsed, nse_issues, _ = nse_adapter.parse_announcements(
        payload=corrupt_nse,
        entity_id=nse_sample.entity_id,
        nse_symbol=nse_sample.source_record_id.split(":", 1)[0],
        raw_payload_ref=nse_sample.raw_payload_reference,
        payload_sha256=nse_sample.payload_sha256,
    )
    assert nse_parsed == []
    assert any(i.failure_reason == "PARSING_FAILURE" for i in nse_issues)

    bse_adapter = BseIndiaAdapter(payload_store=store)
    bse_first = bse_raw_payload["Table"][0]
    corrupt_bse = {
        "Table": [
            {
                **bse_first,
                "DissemDT": None,
                "NEWS_DT": "",
                "DT_TM": None,
                "News_submission_dt": None,
            }
        ]
    }
    bse_parsed, bse_issues, _ = bse_adapter.parse_announcements(
        payload=corrupt_bse,
        entity_id=bse_sample.entity_id,
        scrip_code=bse_sample.source_record_id.split(":", 1)[0],
        raw_payload_ref=bse_sample.raw_payload_reference,
        payload_sha256=bse_sample.payload_sha256,
    )
    assert bse_parsed == []
    assert any(i.failure_reason == "PARSING_FAILURE" for i in bse_issues)

    dq_report = DataQualityVerifier().run_db_verification(session, persist=False)
    checks = {o.check_name: o.status for o in dq_report.outcomes}
    assert checks["db_filings_no_lookahead"] == "PASS"
    assert checks["db_filings_period_end_separation"] == "PASS"
    assert checks["db_ohlcv_entity_referential_integrity"] == "PASS"

    meta_ent = session.execute(select(Entity).where(Entity.cik == "0001326801")).scalar_one()
    meta_2018 = get_entity_metadata_as_of(session, meta_ent.entity_id, datetime(2018, 6, 1, tzinfo=UTC))
    meta_2025 = get_entity_metadata_as_of(session, meta_ent.entity_id, datetime(2025, 6, 1, tzinfo=UTC))
    assert meta_2018 is not None and "Facebook" in meta_2018.legal_name
    assert meta_2025 is not None and "Meta Platforms" in meta_2025.legal_name
    assert meta_2018.entity_id == meta_2025.entity_id == meta_ent.entity_id

    twtr_pre = resolve_identifier_as_of(session, "XNYS", "TWTR", datetime(2022, 6, 1, tzinfo=UTC))
    twtr_post = resolve_identifier_as_of(session, "XNYS", "TWTR", datetime(2024, 6, 1, tzinfo=UTC))
    assert twtr_pre is not None
    assert twtr_post is None

    sivb_pre = resolve_identifier_as_of(session, "XNAS", "SIVB", datetime(2023, 1, 15, tzinfo=UTC))
    sivb_post = resolve_identifier_as_of(session, "XNAS", "SIVB", datetime(2024, 6, 1, tzinfo=UTC))
    assert sivb_pre is not None
    assert sivb_post is None

    hdfc_pre = resolve_identifier_as_of(session, "XNSE", "HDFC", datetime(2023, 6, 1, tzinfo=UTC))
    hdfc_post = resolve_identifier_as_of(session, "XNSE", "HDFC", datetime(2025, 1, 1, tzinfo=UTC))
    hdfcbank_id = resolve_identifier_as_of(session, "XNSE", "HDFCBANK", datetime(2025, 1, 1, tzinfo=UTC))
    assert hdfc_pre is not None
    assert hdfc_post is None
    assert hdfcbank_id is not None
    hdfc_ca = session.execute(
        select(CorporateAction).where(
            CorporateAction.entity_id == hdfc_pre.entity_id,
            CorporateAction.action_type == "MERGER",
        )
    ).scalar_one()
    assert hdfc_ca.successor_entity_id == hdfcbank_id.entity_id
    assert hdfc_ca.announced_at is not None and hdfc_ca.announced_at < hdfc_ca.effective_at

    for f in filings:
        skipped_session = (
            session.execute(
                select(ExchangeCalendar).where(
                    and_(
                        ExchangeCalendar.exchange == f.exchange,
                        ExchangeCalendar.is_trading_day.is_(True),
                        ExchangeCalendar.session_open_utc >= f.published_at_utc,
                        ExchangeCalendar.session_open_utc < f.next_exec_session_open_utc,
                    )
                )
            )
            .scalars()
            .first()
        )
        assert skipped_session is None

    assert map_to_next_exec_session(
        "XNYS", datetime(2026, 11, 26, 15, 0, tzinfo=UTC), db_session=session
    ).next_exec_session_date == date(2026, 11, 27)
    half_day_after_close = datetime(2026, 11, 27, 13, 1, tzinfo=NY_TZ).astimezone(UTC)
    assert map_to_next_exec_session(
        "XNYS", half_day_after_close, db_session=session
    ).next_exec_session_date == date(2026, 11, 30)
    assert map_to_next_exec_session(
        "XNSE", datetime(2026, 12, 25, 10, 0, tzinfo=IST_TZ).astimezone(UTC), db_session=session
    ).next_exec_session_date == date(2026, 12, 28)

    aapl_ent = session.execute(select(Entity).where(Entity.cik == "0000320193")).scalar_one()
    price_provider = YahooFinancePriceProvider(store)
    split_bars, split_actions, _ = price_provider.fetch_daily_history(
        entity_id=aapl_ent.entity_id,
        symbol="AAPL",
        exchange="XNAS",
        currency="USD",
        start_date=date(2020, 8, 24),
        end_date=date(2020, 9, 4),
    )
    assert any(a.action_type == "SPLIT" and a.split_ratio == Decimal("4.0") for a in split_actions)
    upsert_ohlcv_batch(session, [b.model_dump() for b in split_bars])
    upsert_corporate_actions(session, [a.model_dump() for a in split_actions])
    session.flush()

    pre_split_raw = session.execute(
        select(EodPrice).where(
            EodPrice.entity_id == aapl_ent.entity_id,
            EodPrice.trade_date == date(2020, 8, 28),
            EodPrice.adjustment_method == "RAW_UNADJUSTED",
        )
    ).scalar_one()
    pre_split_adj = session.execute(
        select(EodPrice).where(
            EodPrice.entity_id == aapl_ent.entity_id,
            EodPrice.trade_date == date(2020, 8, 28),
            EodPrice.adjustment_method == "SPLIT_AND_DIVIDEND_TOTAL_RETURN",
        )
    ).scalar_one()
    assert pre_split_raw.close is not None and pre_split_adj.close is not None
    assert pre_split_raw.close > pre_split_adj.close
    assert pre_split_adj.close < Decimal("150")

    cal = ExchangeCalendarService()
    cal.sync_to_db(session, "XNAS", date(2025, 1, 1), date(2025, 12, 31), calendar_version="v1-pit-audit")
    session.flush()
    m_v1 = map_to_next_exec_session(
        "XNAS",
        us_sample.published_at_utc,
        db_session=None,
        calendar_version="v1-pit-audit",
    )
    isolated_payload = {
        "entity_id": aapl_ent.entity_id,
        "market": "US",
        "exchange": "XNAS",
        "filing_type": us_sample.filing_type,
        "accession_number": f"{us_sample.accession_number}-v1test",
        "headline": us_sample.headline,
        "reporting_period_end": us_sample.reporting_period_end,
        "source_published_at": us_sample.source_published_at,
        "source_timezone": "America/New_York",
        "published_at_utc": us_sample.published_at_utc,
        "next_exec_session_open_utc": m_v1.next_exec_session_open_utc,
        "next_exec_session_date": m_v1.next_exec_session_date,
        "calendar_version": m_v1.calendar_version,
        "calendar_session_id": m_v1.session_id,
        "source_provider": "sec_edgar",
        "source_record_id": f"{us_sample.source_record_id}-v1test",
        "source_url": us_sample.source_url,
        "retrieved_at": datetime.now(UTC),
        "raw_payload_reference": us_sample.raw_payload_reference,
        "payload_sha256": us_sample.payload_sha256,
        "processing_version": "0.1.0",
        "ingestion_status": "VERIFIED",
    }
    test_fid = upsert_filing(session, isolated_payload)
    map_id = persist_execution_mapping(session, m_v1, filing_id=test_fid)
    session.flush()

    cal.sync_to_db(session, "XNAS", date(2025, 1, 1), date(2025, 12, 31), calendar_version="v2-pit-audit")
    session.flush()

    persisted_f = session.execute(select(Filing).where(Filing.filing_id == test_fid)).scalar_one()
    persisted_m = session.execute(
        select(ExecutionMappingAudit).where(ExecutionMappingAudit.mapping_id == map_id)
    ).scalar_one()
    assert persisted_f.calendar_version == "v1-pit-audit"
    assert persisted_m.calendar_version == "v1-pit-audit"
    session.rollback()


@pytest.mark.integration
@pytest.mark.network
def test_gate_c_double_run_idempotency(pit_test_context: PitAuditContext) -> None:
    s1 = pit_test_context.snapshot_run1
    s2 = pit_test_context.snapshot_run2

    for tbl, cnt in s1.duplicate_counts.items():
        assert cnt == 0, f"Run 1 produced duplicate rows in {tbl}: {cnt}"
    for tbl, cnt in s2.duplicate_counts.items():
        assert cnt == 0, f"Run 2 produced duplicate rows in {tbl}: {cnt}"

    assert s1.filings_total > 0
    assert s2.filings_total >= s1.filings_total
    assert s1.accession_keys <= s2.accession_keys
    assert s1.source_record_keys <= s2.source_record_keys
    for fid, row1 in s1.filings_by_id.items():
        row2 = s2.filings_by_id[fid]
        assert row2[:5] == row1[:5]
        assert len(row2[5]) == 64
    assert s2.filings_by_market_provider.get(("US", "sec_edgar")) == s1.filings_by_market_provider.get(
        ("US", "sec_edgar")
    )
    assert s2.filings_by_market_provider.get(("IN", "nse_india")) == s1.filings_by_market_provider.get(
        ("IN", "nse_india")
    )
    if (
        pit_test_context.in_metrics_run1.entities_failed == pit_test_context.in_metrics_run2.entities_failed
        and pit_test_context.us_metrics_run1.entities_failed == pit_test_context.us_metrics_run2.entities_failed
    ):
        assert s2.filings_total == s1.filings_total

    assert s1.eod_prices_total > 0
    assert s2.eod_prices_total >= s1.eod_prices_total
    for k, val1 in s1.eod_price_values.items():
        assert s2.eod_price_values[k] == val1

    assert s2.corporate_actions_total >= s1.corporate_actions_total
    assert s1.corporate_action_keys <= s2.corporate_action_keys

    assert s1.checkpoints_total > 0
    assert s2.checkpoints_total == s1.checkpoints_total
    assert s2.checkpoint_keys == s1.checkpoint_keys

    runs = pit_test_context.session.execute(select(IngestionRun)).scalars().all()
    us_runs = [r for r in runs if r.pipeline_name == "ingest-us"]
    in_runs = [r for r in runs if r.pipeline_name == "ingest-in"]
    assert len(us_runs) == 2
    assert len(in_runs) == 2


@pytest.mark.integration
@pytest.mark.network
def test_gate_d_sandbox_48_data_completeness_and_taxonomy(pit_test_context: PitAuditContext) -> None:
    session = pit_test_context.session
    univ_report = validate_universe_in_db(session, SANDBOX_48_UNIVERSE_NAME)
    assert univ_report.passed is True, univ_report.failures
    assert univ_report.total_entities == 48
    assert univ_report.active_us_count == 20
    assert univ_report.active_in_count == 20
    assert univ_report.distressed_delisted_count == 8

    member_ids = set(
        session.execute(
            select(UniverseMembership.entity_id).where(UniverseMembership.universe_name == SANDBOX_48_UNIVERSE_NAME)
        )
        .scalars()
        .all()
    )
    assert len(member_ids) == 48

    entities = session.execute(select(Entity).where(Entity.entity_id.in_(member_ids))).scalars().all()
    assert len(entities) == 48
    idents = (
        session.execute(select(SecurityIdentifier).where(SecurityIdentifier.entity_id.in_(member_ids))).scalars().all()
    )
    ticker_by_entity: dict[UUID, str] = {}
    for ident in sorted(idents, key=lambda r: r.valid_from, reverse=True):
        if ident.entity_id not in ticker_by_entity and ident.ticker:
            ticker_by_entity[ident.entity_id] = ident.ticker

    checkpoints = session.execute(select(IngestionCheckpoint)).scalars().all()
    ckpts_by_entity: dict[UUID, list[IngestionCheckpoint]] = {}
    for ckpt in checkpoints:
        ckpts_by_entity.setdefault(ckpt.entity_id, []).append(ckpt)
        assert ckpt.status in ("OK", "PARTIAL", "BLOCKED", "FAILED")
        if ckpt.failure_reason is not None:
            assert ckpt.failure_reason in VALID_FAILURE_REASONS
        if ckpt.status != "OK":
            assert ckpt.failure_reason in VALID_FAILURE_REASONS

    for ent in entities:
        ent_ckpts = ckpts_by_entity.get(ent.entity_id, [])
        assert len(ent_ckpts) >= 1, f"Entity {ent.legal_name} ({ent.entity_id}) missing checkpoint"
        domains = {c.data_domain for c in ent_ckpts}
        assert "PRICES" in domains
        if ent.entity_type == "EQUITY":
            assert "FILINGS" in domains

        assert ent.source_provider not in ("seed", "synthetic", "mock", "fake")
        assert not ent.raw_payload_ref.startswith("seed://")
        assert "SYNTH_" not in ent.source_record_id
        assert "Test Corp" not in ent.legal_name

    eod_counts_by_entity: dict[tuple[UUID, str], int] = {}
    for eid, _exch, _ts, method in pit_test_context.snapshot_run2.eod_price_values:
        eod_counts_by_entity[(eid, method)] = eod_counts_by_entity.get((eid, method), 0) + 1

    active_entities = [e for e in entities if e.status == "ACTIVE"]
    assert len(active_entities) == 40
    for ent in active_entities:
        raw_cnt = eod_counts_by_entity.get((ent.entity_id, "RAW_UNADJUSTED"), 0)
        adj_cnt = eod_counts_by_entity.get((ent.entity_id, "SPLIT_AND_DIVIDEND_TOTAL_RETURN"), 0)
        assert raw_cnt > 0, f"Active entity {ticker_by_entity.get(ent.entity_id)} missing RAW_UNADJUSTED bars"
        assert adj_cnt > 0, f"Active entity {ticker_by_entity.get(ent.entity_id)} missing adjusted bars"

    distressed_by_ticker = {ticker_by_entity.get(e.entity_id): e for e in entities if e.status != "ACTIVE"}
    for delisted_us in ("SIVB", "FRC", "BBBY", "TWTR"):
        ent = distressed_by_ticker[delisted_us]
        price_ckpt = next(c for c in ckpts_by_entity[ent.entity_id] if c.data_domain == "PRICES")
        if price_ckpt.records_ingested == 0:
            assert price_ckpt.failure_reason == "HISTORICAL_COVERAGE_UNAVAILABLE"

    for delisted_in in ("DHFL", "HDFC"):
        ent = distressed_by_ticker[delisted_in]
        price_ckpt = next(c for c in ckpts_by_entity[ent.entity_id] if c.data_domain == "PRICES")
        assert price_ckpt.records_ingested == 0
        assert price_ckpt.failure_reason == "HISTORICAL_COVERAGE_UNAVAILABLE"

    frc_ent = distressed_by_ticker["FRC"]
    frc_sec_ckpt = next(
        c for c in ckpts_by_entity[frc_ent.entity_id] if c.data_domain == "FILINGS" and c.source_provider == "sec_edgar"
    )
    assert frc_sec_ckpt.records_ingested == 0
    assert frc_sec_ckpt.failure_reason == "NO_SOURCE_RECORD"

    store = RawPayloadStore(pit_test_context.raw_dir / "gate_d_historical")
    sec_worker = SecEdgarWorker(user_agent=get_settings().sec_user_agent, payload_store=store, db_session=session)
    for ticker, cik, exch, s_d, e_d in (
        ("SIVB", "0000719739", "XNAS", date(2022, 1, 1), date(2023, 6, 1)),
        ("TWTR", "0001418091", "XNYS", date(2022, 10, 1), date(2022, 12, 10)),
        ("BBBY", "0000886158", "XNAS", date(2023, 4, 1), date(2023, 6, 1)),
    ):
        res = sec_worker.fetch_filings(
            EntityTarget(entity_id=uuid4(), market="US", exchange=exch, ticker=ticker, cik=cik, status="DELISTED"),
            start_date=s_d,
            end_date=e_d,
        )
        assert len(res.filings) >= 1
        assert all(f.published_at_utc <= f.next_exec_session_open_utc for f in res.filings)

    dalalos = DalalOsProviderAdapter(payload_store=store, api_key="")
    dal_res = dalalos.fetch_filings(
        EntityTarget(entity_id=uuid4(), market="IN", exchange="XNSE", ticker="RELIANCE", isin="INE002A01018"),
        start_date=AUDIT_WINDOW_START,
        end_date=AUDIT_WINDOW_END,
    )
    assert dal_res.status == "BLOCKED"
    assert dal_res.filings == []
    assert any(i.failure_reason == "SOURCE_INACCESSIBLE" for i in dal_res.structured_issues)

    missing_bars = session.execute(select(EodPrice).where(EodPrice.is_missing.is_(True))).scalars().all()
    if missing_bars:
        cal_lookup = {
            (r.exchange, r.session_date): r
            for r in session.execute(select(ExchangeCalendar)).scalars().all()
            if r.is_trading_day
        }
        for mb in missing_bars:
            sess = cal_lookup.get((mb.exchange, mb.trade_date))
            if sess is not None:
                assert sess.session_close_utc <= mb.retrieved_at

    dq_audits = session.execute(select(DataQualityAudit)).scalars().all()
    provider_prefixes = ("sec_edgar_", "nse_india_", "bse_india_", "yfinance_")
    for audit in dq_audits:
        if audit.status in ("FAIL", "BLOCKED") and audit.check_name.startswith(provider_prefixes):
            assert any(audit.check_name.endswith(r.lower()) for r in VALID_FAILURE_REASONS)
