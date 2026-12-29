from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import httpx

from pit_research.ingestion import (
    DataQualityVerifier,
    IndiaMarketWorker,
    IngestedOhlcvBar,
    RawPayloadStore,
    SecEdgarWorker,
)
from pit_research.ingestion.market_prices import YahooFinancePriceProvider


def test_sec_edgar_parsing_and_blocked_handling(tmp_path: Path) -> None:
    store = RawPayloadStore(tmp_path)
    eid = uuid4()

    sample_payload = {
        "cik": "0000320193",
        "filings": {
            "recent": {
                "form": ["8-K", "10-Q", "10-K"],
                "accessionNumber": ["0000320193-25-000010", "0000320193-25-000011", "0000320193-25-000012"],
                "acceptanceDateTime": [
                    "2025-01-30T21:30:15.000Z",
                    "",
                    "2025-02-03T13:00:00.000Z",
                ],
                "reportDate": ["2024-12-28", "2024-12-28", "2024-12-28"],
                "primaryDocument": ["a8k.htm", "a10q.htm", "a10k.htm"],
                "primaryDocDescription": ["Results of Operations", "Quarterly", "Annual"],
            }
        },
    }

    def handler(request: httpx.Request) -> httpx.Response:
        if "0000320193" in str(request.url):
            return httpx.Response(200, json=sample_payload)
        return httpx.Response(403, text="Forbidden")

    client = httpx.Client(transport=httpx.MockTransport(handler))
    worker = SecEdgarWorker(
        user_agent="PiTTest/0.1 (qa@example.com)",
        payload_store=store,
        rate_limit_rps=100.0,
        http_client=client,
    )

    filings, result = worker.fetch_company_filings(eid, "320193", "XNAS")
    assert result.status == "PARTIAL"
    assert len(filings) == 2
    assert len(result.issues) == 1

    # 2025-01-30 21:30:15Z is 16:30:15 EST (post-market) -> executes next morning 2025-01-31 14:30Z
    f_post = filings[0]
    assert f_post.published_at_utc == datetime(2025, 1, 30, 21, 30, 15, tzinfo=UTC)
    assert f_post.next_exec_session_date == date(2025, 1, 31)
    assert f_post.next_exec_session_open_utc == datetime(2025, 1, 31, 14, 30, tzinfo=UTC)
    assert f_post.reporting_period_end == date(2024, 12, 28)
    assert f_post.accession_number == "0000320193-25-000010"

    # 2025-02-03 13:00Z is 08:00 EST (pre-market) -> executes same morning 2025-02-03 14:30Z
    f_pre = filings[1]
    assert f_pre.next_exec_session_date == date(2025, 2, 3)
    assert f_pre.next_exec_session_open_utc == datetime(2025, 2, 3, 14, 30, tzinfo=UTC)

    blocked_filings, blocked_res = worker.fetch_company_filings(eid, "999999", "XNYS")
    assert blocked_filings == []
    assert blocked_res.status == "BLOCKED"


def test_india_bse_nse_parsing_and_blocked_transparency(tmp_path: Path) -> None:
    store = RawPayloadStore(tmp_path)
    price_provider = YahooFinancePriceProvider(store)
    eid = uuid4()

    bse_payload = {
        "Table": [
            {
                "NEWSID": "bse-1001",
                "NEWS_DT": "2025-02-03T16:15:00",
                "CATEGORYNAME": "Result",
                "HEADLINE": "Q3 FY25 Financial Results",
                "ATTACHMENTNAME": "res.pdf",
            },
            {
                "NEWSID": "bse-1002",
                "NEWS_DT": "not-a-timestamp",
                "CATEGORYNAME": "Result",
            },
        ]
    }

    def handler(request: httpx.Request) -> httpx.Response:
        if "500325" in str(request.url):
            return httpx.Response(200, json=bse_payload)
        return httpx.Response(403, text="Akamai Blocked")

    client = httpx.Client(transport=httpx.MockTransport(handler))
    worker = IndiaMarketWorker(
        payload_store=store,
        price_provider=price_provider,
        rate_limit_rps=100.0,
        http_client=client,
    )

    filings, res = worker.fetch_bse_announcements(eid, "500325", date(2025, 2, 1), date(2025, 2, 5))
    assert res.status == "PARTIAL"
    assert len(filings) == 1
    # 16:15 IST is post-close on Feb 3 -> Feb 4 09:15 IST = 03:45 UTC
    assert filings[0].published_at_utc == datetime(2025, 2, 3, 10, 45, tzinfo=UTC)
    assert filings[0].next_exec_session_date == date(2025, 2, 4)
    assert filings[0].next_exec_session_open_utc == datetime(2025, 2, 4, 3, 45, tzinfo=UTC)

    blocked_filings, blocked_res = worker.fetch_bse_announcements(eid, "532540", date(2025, 2, 1), date(2025, 2, 5))
    assert blocked_filings == []
    assert blocked_res.status == "BLOCKED"


def test_data_quality_verifier_flags_missing_and_invalid_bars(tmp_path: Path) -> None:
    verifier = DataQualityVerifier()
    eid = uuid4()
    now = datetime(2025, 2, 1, 16, 0, tzinfo=UTC)

    bars = [
        IngestedOhlcvBar(
            entity_id=eid,
            exchange="XNYS",
            trade_date=date(2025, 1, 30),
            timestamp=now,
            open=Decimal("100"),
            high=Decimal("95"),
            low=Decimal("102"),
            close=Decimal("100"),
            currency="USD",
            adjustment_method="RAW_UNADJUSTED",
            is_missing=False,
            source_provider="test",
            source_record_id="bad-1",
            retrieved_at=now,
            raw_payload_ref="test://1",
            processing_version="0.1.0",
        ),
        IngestedOhlcvBar(
            entity_id=eid,
            exchange="XNYS",
            trade_date=date(2025, 1, 31),
            timestamp=now,
            currency="USD",
            adjustment_method="RAW_UNADJUSTED",
            is_missing=True,
            source_provider="test",
            source_record_id="miss-1",
            retrieved_at=now,
            raw_payload_ref="test://2",
            processing_version="0.1.0",
        ),
    ]
    outcomes = verifier.verify_ohlcv_in_memory(bars)
    statuses = {o.check_name: o.status for o in outcomes}
    assert statuses["ohlc_bounds_and_positivity"] == "FAIL"
    assert statuses["missing_trading_session_bars"] == "FAIL"
