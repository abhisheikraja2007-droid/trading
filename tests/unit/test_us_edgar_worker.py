import copy
from datetime import UTC, date, datetime
from pathlib import Path
from uuid import uuid4

import httpx
import pytest

from ingestion.us_edgar_worker import (
    DEFAULT_SEC_FORMS,
    REQUIRED_BASE_FORMS,
    SEC_API_EVALUATION,
    SEC_MAX_RATE_LIMIT_RPS,
    SecEdgarWorker,
    UsEdgarWorker,
)
from pit_research.config import get_settings
from pit_research.ingestion.base import RawPayloadStore
from pit_research.ingestion.contracts import (
    BaseMarketWorker,
    EntityTarget,
    FilingProviderAdapter,
    FilingRecord,
)
from pit_research.ingestion.retry import RetryConfig


def _sec_user_agent() -> str:
    return get_settings().sec_user_agent


def test_wrapper_exports_and_protocols(tmp_path: Path) -> None:
    store = RawPayloadStore(tmp_path)
    sec_worker = SecEdgarWorker(user_agent=_sec_user_agent(), payload_store=store, rate_limit_rps=25.0)
    us_worker = UsEdgarWorker(user_agent=_sec_user_agent(), payload_store=store)

    assert isinstance(sec_worker, FilingProviderAdapter)
    assert isinstance(us_worker, BaseMarketWorker)
    assert sec_worker.rate_limiter.requests_per_second <= SEC_MAX_RATE_LIMIT_RPS
    assert REQUIRED_BASE_FORMS.issubset(DEFAULT_SEC_FORMS)
    assert SEC_API_EVALUATION["selected_approach"] == "official_sec_edgar_rest_apis"
    assert SEC_API_EVALUATION["edgartools_installed"] is False
    assert UsEdgarWorker.resolve_yahoo_symbol(
        EntityTarget(entity_id=uuid4(), market="US", exchange="XNYS", ticker="BRK.B")
    ) == "BRK-B"


def test_user_agent_and_rate_limit_validation(tmp_path: Path) -> None:
    store = RawPayloadStore(tmp_path)
    with pytest.raises(ValueError, match="User-Agent"):
        SecEdgarWorker(user_agent="invalid-ua-no-email", payload_store=store)
    with pytest.raises(ValueError, match="positive"):
        SecEdgarWorker(user_agent=_sec_user_agent(), payload_store=store, rate_limit_rps=0.0)


def test_missing_and_invalid_cik_handling(tmp_path: Path) -> None:
    store = RawPayloadStore(tmp_path)
    worker = SecEdgarWorker(user_agent=_sec_user_agent(), payload_store=store)
    missing_target = EntityTarget(entity_id=uuid4(), market="US", exchange="XNAS", ticker="AAPL", cik=None)
    res_missing = worker.fetch_filings(missing_target, date(2025, 1, 1), date(2025, 12, 31))
    assert res_missing.status == "FAILED"
    assert res_missing.structured_issues[0].failure_reason == "UNSUPPORTED_IDENTIFIER"

    bad_target = EntityTarget(entity_id=uuid4(), market="US", exchange="XNAS", ticker="AAPL", cik="NOT_A_CIK")
    res_bad = worker.fetch_filings(bad_target, date(2025, 1, 1), date(2025, 12, 31))
    assert res_bad.status == "FAILED"
    assert res_bad.structured_issues[0].failure_reason == "UNSUPPORTED_IDENTIFIER"


def test_http_403_blocked_and_429_retry_backoff(tmp_path: Path) -> None:
    store = RawPayloadStore(tmp_path)
    target = EntityTarget(entity_id=uuid4(), market="US", exchange="XNAS", ticker="AAPL", cik="0000320193")

    blocked_client = httpx.Client(transport=httpx.MockTransport(lambda req: httpx.Response(403)))
    blocked_worker = SecEdgarWorker(
        user_agent=_sec_user_agent(),
        payload_store=store,
        http_client=blocked_client,
    )
    blocked_res = blocked_worker.fetch_filings(target, date(2025, 1, 1), date(2025, 12, 31))
    assert blocked_res.status == "BLOCKED"
    assert blocked_res.structured_issues[0].failure_reason == "SOURCE_INACCESSIBLE"
    assert blocked_res.structured_issues[0].http_status == 403

    attempts = {"count": 0}

    def _rate_limited_handler(request: httpx.Request) -> httpx.Response:
        attempts["count"] += 1
        return httpx.Response(429, headers={"Retry-After": "0"})

    retry_client = httpx.Client(transport=httpx.MockTransport(_rate_limited_handler))
    retry_worker = SecEdgarWorker(
        user_agent=_sec_user_agent(),
        payload_store=store,
        http_client=retry_client,
        retry_config=RetryConfig(max_attempts=3, base_delay_seconds=0.01, max_delay_seconds=0.02, jitter_ratio=0.0),
    )
    retry_res = retry_worker.fetch_filings(target, date(2025, 1, 1), date(2025, 12, 31))
    assert attempts["count"] == 3
    assert retry_res.status == "BLOCKED"
    assert retry_res.structured_issues[0].failure_reason == "SOURCE_INACCESSIBLE"


def test_live_sec_edgar_forms_xbrl_and_same_day_filings(tmp_path: Path) -> None:
    store = RawPayloadStore(tmp_path)
    worker = SecEdgarWorker(
        user_agent=_sec_user_agent(),
        payload_store=store,
        fetch_xbrl_summary=True,
    )
    aapl_target = EntityTarget(
        entity_id=uuid4(),
        market="US",
        exchange="XNAS",
        ticker="AAPL",
        cik="0000320193",
    )
    res = worker.fetch_filings(
        target=aapl_target,
        start_date=date(2024, 1, 1),
        end_date=date(2026, 12, 31),
        target_forms={"10-K", "10-Q", "8-K", "4", "DEF 14A"},
    )
    assert res.status in ("OK", "PARTIAL")
    assert len(res.filings) >= 10
    forms_seen = {f.filing_type for f in res.filings}
    assert {"10-K", "10-Q", "8-K", "4", "DEF 14A"}.issubset(forms_seen)

    ten_k = next(f for f in res.filings if f.filing_type == "10-K")
    assert isinstance(ten_k, FilingRecord)
    assert ten_k.document_metadata is not None
    assert ten_k.document_metadata["company_name"] == "Apple Inc."
    assert ten_k.document_metadata["is_xbrl"] is True
    assert ten_k.document_metadata["filing_summary_url"] is not None
    assert "xbrl_summary" in ten_k.document_metadata
    assert ten_k.document_metadata["xbrl_summary"]["report_count"] > 0
    assert ten_k.reporting_period_end is not None
    assert ten_k.published_at_utc.date() > ten_k.reporting_period_end
    assert ten_k.next_exec_session_open_utc >= ten_k.published_at_utc
    assert Path(ten_k.raw_payload_reference).exists()

    accession_numbers = [f.accession_number for f in res.filings]
    assert len(accession_numbers) == len(set(accession_numbers))


def test_live_sec_edgar_pagination_amendments_and_distressed_registrants(tmp_path: Path) -> None:
    store = RawPayloadStore(tmp_path)
    worker = SecEdgarWorker(user_agent=_sec_user_agent(), payload_store=store)

    sivb_target = EntityTarget(
        entity_id=uuid4(),
        market="US",
        exchange="XNAS",
        ticker="SIVB",
        cik="0000719739",
        status="DELISTED",
    )
    sivb_res = worker.fetch_filings(
        target=sivb_target,
        start_date=date(2015, 1, 1),
        end_date=date(2024, 1, 1),
    )
    assert sivb_res.status in ("OK", "PARTIAL")
    assert sivb_res.metadata["pages_fetched"] >= 2
    sivb_forms = {f.filing_type for f in sivb_res.filings}
    assert "25-NSE" in sivb_forms
    assert any(f.endswith("/A") for f in sivb_forms)
    assert any(f.published_at_utc.year == 2015 for f in sivb_res.filings)

    twtr_target = EntityTarget(
        entity_id=uuid4(),
        market="US",
        exchange="XNYS",
        ticker="TWTR",
        cik="0001418091",
        status="ACQUIRED",
    )
    twtr_res = worker.fetch_filings(
        target=twtr_target,
        start_date=date(2022, 10, 25),
        end_date=date(2022, 12, 5),
    )
    assert twtr_res.status in ("OK", "PARTIAL")
    assert any(f.filing_type == "25-NSE" for f in twtr_res.filings)
    twtr_dec3 = [f for f in twtr_res.filings if f.published_at_utc.date() == date(2022, 12, 3)]
    assert len(twtr_dec3) >= 2
    assert len({f.accession_number for f in twtr_dec3}) == len(twtr_dec3)

    frc_target = EntityTarget(
        entity_id=uuid4(),
        market="US",
        exchange="XNYS",
        ticker="FRC",
        cik="0001132979",
        status="ACQUIRED",
    )
    frc_res = worker.fetch_filings(
        target=frc_target,
        start_date=date(2022, 1, 1),
        end_date=date(2024, 1, 1),
    )
    assert frc_res.filings == []
    assert frc_res.status == "PARTIAL"
    assert any(issue.failure_reason == "NO_SOURCE_RECORD" for issue in frc_res.structured_issues)


def test_missing_acceptance_datetime_and_duplicate_rejection_using_real_sec_payload(tmp_path: Path) -> None:
    store = RawPayloadStore(tmp_path)
    worker = SecEdgarWorker(user_agent=_sec_user_agent(), payload_store=store)
    with httpx.Client(timeout=20.0, headers={"User-Agent": _sec_user_agent()}) as client:
        resp = client.get("https://data.sec.gov/submissions/CIK0000320193.json")
        resp.raise_for_status()
        real_payload = resp.json()

    mutated = copy.deepcopy(real_payload)
    recent = mutated["filings"]["recent"]
    ten_k_idx = next(i for i, form in enumerate(recent["form"]) if form == "10-K")
    missing_acc_no = recent["accessionNumber"][ten_k_idx]
    recent["acceptanceDateTime"][ten_k_idx] = ""

    raw_ref, sha = store.save_json("sec_edgar", "real_aapl_mutated_check", mutated)
    seen: set[str] = set()
    filings, issues, rejected, duplicates = worker.parse_submissions_with_diagnostics(
        payload=mutated,
        entity_id=uuid4(),
        exchange="XNAS",
        cik="0000320193",
        raw_payload_ref=raw_ref,
        payload_sha256=sha,
        since_date=date(2025, 1, 1),
        seen_accessions=seen,
        ticker="AAPL",
    )
    assert rejected == 1
    assert duplicates == 0
    assert all(f.accession_number != missing_acc_no for f in filings)
    assert any(
        issue.failure_reason == "PARSING_FAILURE" and missing_acc_no in issue.message
        for issue in issues
    )

    filings_second, _, _, duplicates_second = worker.parse_submissions_with_diagnostics(
        payload=mutated,
        entity_id=uuid4(),
        exchange="XNAS",
        cik="0000320193",
        raw_payload_ref=raw_ref,
        payload_sha256=sha,
        since_date=date(2025, 1, 1),
        seen_accessions=seen,
        ticker="AAPL",
    )
    assert filings_second == []
    assert duplicates_second == len(filings)


def test_pre_calendar_historical_filing_handled_gracefully(tmp_path: Path) -> None:
    store = RawPayloadStore(tmp_path)
    worker = SecEdgarWorker(user_agent=_sec_user_agent(), payload_store=store)
    with httpx.Client(timeout=20.0, headers={"User-Agent": _sec_user_agent()}) as client:
        resp = client.get("https://data.sec.gov/submissions/CIK0000320193-submissions-001.json")
        resp.raise_for_status()
        archive_payload = resp.json()

    raw_ref, sha = store.save_json("sec_edgar", "real_aapl_archive_001", archive_payload)
    filings, issues, rejected, _ = worker.parse_submissions_with_diagnostics(
        payload=archive_payload,
        entity_id=uuid4(),
        exchange="XNAS",
        cik="0000320193",
        raw_payload_ref=raw_ref,
        payload_sha256=sha,
        target_forms={"10-K"},
        since_date=date(2005, 1, 1),
        end_date=date(2006, 12, 31),
        ticker="AAPL",
    )
    assert filings == []
    assert rejected >= 1
    assert any(issue.failure_reason == "HISTORICAL_COVERAGE_UNAVAILABLE" for issue in issues)


def test_live_us_edgar_worker_combined_filings_and_yfinance_prices(tmp_path: Path) -> None:
    store = RawPayloadStore(tmp_path)
    worker = UsEdgarWorker(user_agent=_sec_user_agent(), payload_store=store)

    brk_target = EntityTarget(
        entity_id=uuid4(),
        market="US",
        exchange="XNYS",
        ticker="BRK.B",
        cik="0001067983",
        currency="USD",
    )
    brk_res = worker.ingest_entity(
        target=brk_target,
        start_date=date(2025, 1, 1),
        end_date=date(2025, 6, 30),
        target_forms={"10-K", "10-Q", "8-K"},
    )
    assert brk_res.status in ("OK", "PARTIAL")
    assert brk_res.metadata["yahoo_symbol"] == "BRK-B"
    assert len(brk_res.filings) >= 1
    methods = {b.adjustment_method for b in brk_res.ohlcv_bars if not b.is_missing}
    assert methods == {"RAW_UNADJUSTED", "SPLIT_AND_DIVIDEND_TOTAL_RETURN"}

    twtr_target = EntityTarget(
        entity_id=uuid4(),
        market="US",
        exchange="XNYS",
        ticker="TWTR",
        cik="0001418091",
        status="ACQUIRED",
    )
    twtr_res = worker.ingest_entity(
        target=twtr_target,
        start_date=date(2022, 10, 1),
        end_date=date(2022, 12, 5),
        target_forms={"8-K", "25-NSE"},
    )
    assert twtr_res.status == "PARTIAL"
    assert len(twtr_res.filings) >= 1
    assert twtr_res.ohlcv_bars == []
    assert any(issue.failure_reason == "HISTORICAL_COVERAGE_UNAVAILABLE" for issue in twtr_res.structured_issues)
    assert datetime.now(UTC) >= max(f.retrieved_at for f in twtr_res.filings)
