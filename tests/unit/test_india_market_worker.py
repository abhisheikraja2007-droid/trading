import importlib.util
import json
from datetime import date
from pathlib import Path
from uuid import uuid4

from ingestion.india_market_worker import (
    IndiaMarketWorker as ReexportedIndiaMarketWorker,
)
from ingestion.india_market_worker import (
    parse_indian_timestamp as reexported_parse_indian_timestamp,
)
from pit_research.ingestion import (
    BaseMarketWorker,
    DataQualityVerifier,
    EntityTarget,
    FilingProviderAdapter,
    PriceProviderAdapter,
    RawPayloadStore,
)
from pit_research.ingestion.india_market import (
    BseIndiaAdapter,
    DalalOsProviderAdapter,
    IndiaMarketWorker,
    NseIndiaAdapter,
    parse_indian_timestamp,
)
from pit_research.ingestion.market_prices import YahooFinancePriceProvider


def test_protocols_and_thin_wrapper_exports(tmp_path: Path) -> None:
    store = RawPayloadStore(tmp_path)
    price_provider = YahooFinancePriceProvider(store)
    worker = IndiaMarketWorker(payload_store=store, price_provider=price_provider)

    assert isinstance(worker, BaseMarketWorker)
    assert isinstance(worker.nse_adapter, FilingProviderAdapter)
    assert isinstance(worker.bse_adapter, FilingProviderAdapter)
    assert isinstance(worker.dalalos_adapter, FilingProviderAdapter)
    assert isinstance(price_provider, PriceProviderAdapter)
    assert ReexportedIndiaMarketWorker is IndiaMarketWorker
    assert reexported_parse_indian_timestamp is parse_indian_timestamp


def test_dalalos_isolation_and_absence_reporting(tmp_path: Path) -> None:
    assert importlib.util.find_spec("dalalos") is None
    store = RawPayloadStore(tmp_path)
    adapter = DalalOsProviderAdapter(payload_store=store, api_key="")
    caps = adapter.describe_capabilities()
    assert caps["pypi_package"] == "dalalos"
    assert caps["base_url"] == "https://mcp.dalalos.in/v1"
    assert caps["installed_in_venv"] is False
    assert caps["api_key_configured"] is False

    target = EntityTarget(
        entity_id=uuid4(),
        market="IN",
        exchange="XNSE",
        ticker="TCS",
        isin="INE467B01029",
        currency="INR",
    )
    res = adapter.fetch_filings(target, date(2026, 12, 1), date(2026, 12, 29))
    assert res.provider == "dalalos"
    assert res.status == "BLOCKED"
    assert res.filings == []
    assert any(i.failure_reason == "SOURCE_INACCESSIBLE" for i in res.structured_issues)


def test_live_nse_announcements_and_timestamp_rules(tmp_path: Path) -> None:
    store = RawPayloadStore(tmp_path)
    adapter = NseIndiaAdapter(payload_store=store)
    target = EntityTarget(
        entity_id=uuid4(),
        market="IN",
        exchange="XNSE",
        ticker="RELIANCE",
        isin="INE002A01018",
        currency="INR",
    )
    res = adapter.fetch_filings(target, date(2026, 11, 1), date(2026, 12, 29))
    assert res.status in ("OK", "PARTIAL")
    assert len(res.filings) >= 1
    for filing in res.filings:
        assert filing.market == "IN"
        assert filing.exchange == "XNSE"
        assert filing.source_timezone == "Asia/Kolkata"
        assert filing.published_at_utc <= filing.next_exec_session_open_utc
        assert Path(filing.raw_payload_reference).exists()
        doc_meta = getattr(filing, "document_metadata", None)
        assert isinstance(doc_meta, dict)
        assert str(doc_meta["source_published_at_ist"]).endswith("+05:30")

    outcomes = DataQualityVerifier().verify_filings_in_memory(res.filings)
    assert all(o.status == "PASS" for o in outcomes)

    dhfl_target = EntityTarget(
        entity_id=uuid4(),
        market="IN",
        exchange="XNSE",
        ticker="DHFL",
        currency="INR",
        status="DELISTED",
    )
    dhfl_res = adapter.fetch_filings(dhfl_target, date(2021, 1, 1), date(2021, 12, 31))
    assert dhfl_res.status in ("OK", "PARTIAL")
    assert len(dhfl_res.filings) >= 1

    raw_file = Path(res.filings[0].raw_payload_reference)
    live_rows = json.loads(raw_file.read_text(encoding="utf-8"))
    corrupted_row = {**live_rows[0], "an_dt": None, "exchdisstime": "-", "sort_date": ""}
    rejected_filings, struct_issues, _ = adapter.parse_announcements(
        payload=[corrupted_row],
        entity_id=target.entity_id,
        nse_symbol="RELIANCE",
        raw_payload_ref=str(raw_file),
        payload_sha256=res.filings[0].payload_sha256,
    )
    assert rejected_filings == []
    assert any(i.failure_reason == "PARSING_FAILURE" for i in struct_issues)


def test_live_bse_scrip_resolution_and_chunked_announcements(tmp_path: Path) -> None:
    store = RawPayloadStore(tmp_path)
    adapter = BseIndiaAdapter(payload_store=store)

    expected = [
        ("RELIANCE", "INE002A01018", "500325"),
        ("YESBANK", "INE528G01035", "532648"),
        ("DHFL", None, "511072"),
        ("HDFC", None, "500010"),
        ("JETAIRWAYS", None, "532617"),
    ]
    for ticker, isin, expected_scrip in expected:
        target = EntityTarget(
            entity_id=uuid4(),
            market="IN",
            exchange="XNSE",
            ticker=ticker,
            isin=isin,
            currency="INR",
        )
        scrip_cd, _ = adapter.resolve_scrip_code(target)
        assert scrip_cd == expected_scrip

    reliance_target = EntityTarget(
        entity_id=uuid4(),
        market="IN",
        exchange="XNSE",
        ticker="RELIANCE",
        isin="INE002A01018",
        currency="INR",
    )
    res = adapter.fetch_filings(reliance_target, date(2025, 10, 1), date(2026, 12, 29))
    assert res.status in ("OK", "PARTIAL")
    assert len(res.filings) >= 1
    assert all(f.exchange == "XBOM" for f in res.filings)
    assert all(f.published_at_utc <= f.next_exec_session_open_utc for f in res.filings)
    assert res.metadata["scrip_code"] == "500325"

    index_target = EntityTarget(
        entity_id=uuid4(),
        market="IN",
        exchange="XNSE",
        ticker="^NSEI",
        currency="INR",
        entity_type="INDEX",
    )
    idx_res = adapter.fetch_filings(index_target, date(2026, 12, 1), date(2026, 12, 29))
    assert idx_res.status == "FAILED"
    assert any(i.failure_reason == "UNSUPPORTED_IDENTIFIER" for i in idx_res.structured_issues)


def test_live_india_ohlcv_and_delisted_failure_categorization(tmp_path: Path) -> None:
    store = RawPayloadStore(tmp_path)
    worker = IndiaMarketWorker(payload_store=store)

    reliance = EntityTarget(
        entity_id=uuid4(),
        market="IN",
        exchange="XNSE",
        ticker="RELIANCE",
        isin="INE002A01018",
        yahoo_symbol="RELIANCE.NS",
        currency="INR",
    )
    rel_res = worker.ingest_entity(
        reliance,
        date(2026, 11, 1),
        date(2026, 12, 29),
        include_prices=True,
        include_nse=False,
        include_bse=False,
    )
    assert rel_res.status in ("OK", "PARTIAL")
    methods = {b.adjustment_method for b in rel_res.ohlcv_bars}
    assert "RAW_UNADJUSTED" in methods
    assert "SPLIT_AND_DIVIDEND_TOTAL_RETURN" in methods
    dq_outcomes = DataQualityVerifier().verify_ohlcv_in_memory(rel_res.ohlcv_bars)
    assert any(o.check_name == "ohlc_bounds_and_positivity" and o.status == "PASS" for o in dq_outcomes)

    for delisted_ticker in ("DHFL", "HDFC"):
        delisted_target = EntityTarget(
            entity_id=uuid4(),
            market="IN",
            exchange="XNSE",
            ticker=delisted_ticker,
            yahoo_symbol=f"{delisted_ticker}.NS",
            currency="INR",
            status="DELISTED",
        )
        d_res = worker.ingest_entity(
            delisted_target,
            date(2026, 11, 1),
            date(2026, 12, 29),
            include_prices=True,
            include_nse=False,
            include_bse=False,
        )
        assert d_res.status == "FAILED"
        assert d_res.ohlcv_bars == []
        assert any(i.failure_reason == "HISTORICAL_COVERAGE_UNAVAILABLE" for i in d_res.structured_issues)
