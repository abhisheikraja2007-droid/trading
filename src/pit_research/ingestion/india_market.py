from datetime import UTC, date, datetime
from typing import Any
from uuid import UUID
from zoneinfo import ZoneInfo

import httpx

from pit_research.calendars import map_to_next_exec_session
from pit_research.db.temporal import normalize_to_utc
from pit_research.ingestion.base import (
    IngestedCorporateAction,
    IngestedFiling,
    IngestedOhlcvBar,
    IngestionResult,
    RawPayloadStore,
    TokenBucketRateLimiter,
)
from pit_research.ingestion.market_prices import PriceProvider

BSE_ANNOUNCEMENTS_URL = "https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w"
NSE_ANNOUNCEMENTS_URL = "https://www.nseindia.com/api/corporate-announcements"
IST = ZoneInfo("Asia/Kolkata")


def _parse_indian_timestamp(raw_dt: str | None) -> datetime | None:
    if not raw_dt or not isinstance(raw_dt, str):
        return None
    cleaned = raw_dt.strip()
    formats = (
        "%Y-%m-%dT%H:%M:%S.%f",
        "%Y-%m-%dT%H:%M:%S",
        "%d-%b-%Y %H:%M:%S",
        "%d/%m/%Y %H:%M:%S",
        "%Y-%m-%d %H:%M:%S",
    )
    for fmt in formats:
        try:
            dt = datetime.strptime(cleaned, fmt)
            return normalize_to_utc(dt, "Asia/Kolkata")
        except ValueError:
            continue
    try:
        parsed = datetime.fromisoformat(cleaned.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            return normalize_to_utc(parsed, "Asia/Kolkata")
        return parsed.astimezone(UTC)
    except ValueError:
        return None


class IndiaMarketWorker:
    def __init__(
        self,
        payload_store: RawPayloadStore,
        price_provider: PriceProvider,
        rate_limit_rps: float = 2.0,
        timeout_seconds: float = 30.0,
        processing_version: str = "0.1.0",
        http_client: httpx.Client | None = None,
    ) -> None:
        self.payload_store = payload_store
        self.price_provider = price_provider
        self.rate_limiter = TokenBucketRateLimiter(rate_limit_rps)
        self.timeout_seconds = timeout_seconds
        self.processing_version = processing_version
        self._external_client = http_client

    def parse_bse_announcements(
        self,
        payload: dict[str, Any],
        entity_id: UUID,
        scrip_code: str,
        raw_payload_ref: str,
        payload_sha256: str,
    ) -> tuple[list[IngestedFiling], list[str]]:
        rows = payload.get("Table", [])
        retrieved_at = datetime.now(UTC)
        filings: list[IngestedFiling] = []
        issues: list[str] = []

        for idx, item in enumerate(rows):
            news_id = str(item.get("NEWSID") or "").strip()
            raw_ts = item.get("NEWS_DT") or item.get("DT_TM")
            pub_utc = _parse_indian_timestamp(raw_ts)
            if not news_id or pub_utc is None:
                issues.append(f"Rejected BSE announcement at index {idx} (scrip={scrip_code}): invalid NEWS_DT/NEWSID.")
                continue

            exec_map = map_to_next_exec_session("XBOM", pub_utc)
            category = str(item.get("CATEGORYNAME") or "CORPORATE_ANNOUNCEMENT").strip()
            headline = str(item.get("HEADLINE") or item.get("NEWSSUB") or category).strip()
            att_name = str(item.get("ATTACHMENTNAME") or "").strip()
            source_url = f"https://www.bseindia.com/xml-data/corpfiling/AttachLive/{att_name}" if att_name else None

            filings.append(
                IngestedFiling(
                    entity_id=entity_id,
                    market="IN",
                    exchange="XBOM",
                    filing_type=category,
                    headline=headline,
                    reporting_period_end=None,
                    source_published_at=pub_utc.astimezone(IST),
                    source_timezone="Asia/Kolkata",
                    published_at_utc=pub_utc,
                    next_exec_session_open_utc=exec_map.next_exec_session_open_utc,
                    next_exec_session_date=exec_map.next_exec_session_date,
                    calendar_version=exec_map.calendar_version,
                    calendar_session_id=exec_map.session_id,
                    source_provider="bse_india",
                    source_record_id=f"{scrip_code}:{news_id}",
                    source_url=source_url,
                    retrieved_at=retrieved_at,
                    raw_payload_reference=raw_payload_ref,
                    payload_sha256=payload_sha256,
                    processing_version=self.processing_version,
                    ingestion_status="VERIFIED",
                )
            )
        return filings, issues

    def parse_nse_announcements(
        self,
        payload: list[dict[str, Any]],
        entity_id: UUID,
        nse_symbol: str,
        raw_payload_ref: str,
        payload_sha256: str,
    ) -> tuple[list[IngestedFiling], list[str]]:
        retrieved_at = datetime.now(UTC)
        filings: list[IngestedFiling] = []
        issues: list[str] = []

        for idx, item in enumerate(payload):
            raw_ts = item.get("an_dt") or item.get("sort_date")
            pub_utc = _parse_indian_timestamp(raw_ts)
            seq_id = str(item.get("seq_id") or item.get("attchmntFile") or f"{nse_symbol}-{idx}").strip()
            if pub_utc is None:
                issues.append(f"Rejected NSE announcement at index {idx} ({nse_symbol}): invalid an_dt.")
                continue

            exec_map = map_to_next_exec_session("XNSE", pub_utc)
            desc = str(item.get("desc") or "CORPORATE_ANNOUNCEMENT").strip()
            headline = str(item.get("attchmntText") or desc).strip()
            att_url = str(item.get("attchmntFile") or "").strip() or None

            filings.append(
                IngestedFiling(
                    entity_id=entity_id,
                    market="IN",
                    exchange="XNSE",
                    filing_type=desc,
                    headline=headline,
                    reporting_period_end=None,
                    source_published_at=pub_utc.astimezone(IST),
                    source_timezone="Asia/Kolkata",
                    published_at_utc=pub_utc,
                    next_exec_session_open_utc=exec_map.next_exec_session_open_utc,
                    next_exec_session_date=exec_map.next_exec_session_date,
                    calendar_version=exec_map.calendar_version,
                    calendar_session_id=exec_map.session_id,
                    source_provider="nse_india",
                    source_record_id=f"{nse_symbol}:{seq_id}",
                    source_url=att_url,
                    retrieved_at=retrieved_at,
                    raw_payload_reference=raw_payload_ref,
                    payload_sha256=payload_sha256,
                    processing_version=self.processing_version,
                    ingestion_status="VERIFIED",
                )
            )
        return filings, issues

    def fetch_bse_announcements(
        self,
        entity_id: UUID,
        scrip_code: str,
        start_date: date,
        end_date: date,
    ) -> tuple[list[IngestedFiling], IngestionResult]:
        params = {
            "pageno": "1",
            "strCat": "-1",
            "strPrevDate": start_date.strftime("%Y%m%d"),
            "strScrip": scrip_code,
            "strSearch": "P",
            "strToDate": end_date.strftime("%Y%m%d"),
            "strType": "C",
        }
        headers = {
            "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/120.0.0.0 Safari/537.36",
            "Referer": "https://www.bseindia.com/",
            "Accept": "application/json, text/plain, */*",
        }
        self.rate_limiter.acquire()
        client = self._external_client or httpx.Client(timeout=self.timeout_seconds, headers=headers)
        close_client = self._external_client is None
        try:
            resp = client.get(BSE_ANNOUNCEMENTS_URL, params=params, headers=headers)
            if resp.status_code in (401, 403, 429):
                return [], IngestionResult(
                    provider="bse_india",
                    status="BLOCKED",
                    issues=[f"BSE API blocked/rate-limited (HTTP {resp.status_code}) for scrip {scrip_code}."],
                )
            resp.raise_for_status()
            payload = resp.json()
            raw_ref, sha = self.payload_store.save_json("bse_india", f"ann_{scrip_code}", payload)
            filings, issues = self.parse_bse_announcements(payload, entity_id, scrip_code, raw_ref, sha)
            return filings, IngestionResult(
                provider="bse_india",
                status="PARTIAL" if issues else "OK",
                filings_ingested=len(filings),
                issues=issues,
            )
        except Exception as exc:
            return [], IngestionResult(
                provider="bse_india",
                status="FAILED",
                issues=[f"BSE fetch failed for scrip {scrip_code}: {exc}"],
            )
        finally:
            if close_client:
                client.close()

    def fetch_yahoo_ohlcv_fallback(
        self,
        entity_id: UUID,
        yahoo_symbol: str,
        exchange: str,
        start_date: date,
        end_date: date,
    ) -> tuple[list[IngestedOhlcvBar], list[IngestedCorporateAction], IngestionResult]:
        bars, actions, issues = self.price_provider.fetch_daily_history(
            entity_id=entity_id,
            symbol=yahoo_symbol,
            exchange=exchange,
            currency="INR",
            start_date=start_date,
            end_date=end_date,
        )
        missing_count = sum(1 for b in bars if b.is_missing)
        status = "OK" if bars and not issues else ("PARTIAL" if bars else "FAILED")
        return (
            bars,
            actions,
            IngestionResult(
                provider="yfinance",
                status=status,
                ohlcv_bars_ingested=len(bars),
                corporate_actions_ingested=len(actions),
                missing_bars_flagged=missing_count,
                issues=issues,
            ),
        )
