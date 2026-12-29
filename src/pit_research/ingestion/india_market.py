import csv
import io
import os
from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime, timedelta
from typing import Any, Literal, Protocol, cast
from uuid import UUID, uuid4
from zoneinfo import ZoneInfo

import httpx
from curl_cffi import requests as cf_requests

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
from pit_research.ingestion.contracts import (
    EntityTarget,
    FailureReason,
    FilingRecord,
    IngestionIssue,
    IngestionMetrics,
    ProviderFetchResult,
    WorkerStatus,
)
from pit_research.ingestion.market_prices import PriceProvider, YahooFinancePriceProvider
from pit_research.ingestion.retry import (
    ConfigurableRateLimiter,
    RetryableHttpError,
    RetryConfig,
    execute_with_retry,
    parse_retry_after,
)

IST = ZoneInfo("Asia/Kolkata")

NSE_HOME_URL = "https://www.nseindia.com"
NSE_ANNOUNCEMENTS_URL = "https://www.nseindia.com/api/corporate-announcements"
NSE_EQUITY_L_URL = "https://archives.nseindia.com/content/equities/EQUITY_L.csv"

BSE_HOME_URL = "https://www.bseindia.com/"
BSE_ANNOUNCEMENTS_URL = "https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w"
BSE_SCRIP_LIST_URL = "https://api.bseindia.com/BseIndiaAPI/api/ListofScripData/w"

DALALOS_API_BASE_URL = "https://mcp.dalalos.in/v1"
DALALOS_LIMITATION_SUMMARY = (
    "PyPI package `dalalos==0.1.0` wraps the hosted DalalOS REST API (https://mcp.dalalos.in/v1) and is NOT "
    "installed in .venv; DALALOS_API_KEY is unconfigured in this environment. Verified limits: requires paid/free-tier "
    "API key (401 without key, credit-metered 402), events endpoint covers BSE announcements only (not NSE direct), "
    "price_history caps daily bars at 1825 days / 750 bars per call (longer spans degrade to weekly bars), and "
    "financials/shareholding span at most 10 years."
)

DEFAULT_BROWSER_HEADERS: dict[str, str] = {
    "User-Agent": (
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9",
}


class _ResponseProtocol(Protocol):
    @property
    def status_code(self) -> int: ...

    @property
    def text(self) -> str: ...

    @property
    def content(self) -> bytes: ...

    @property
    def headers(self) -> Mapping[str, str]: ...

    def json(self) -> Any: ...


class _HttpSessionProtocol(Protocol):
    def get(self, url: str, **kwargs: Any) -> _ResponseProtocol: ...

    def close(self) -> Any: ...


def parse_indian_timestamp(raw_dt: Any) -> tuple[datetime, datetime] | None:
    """Parse an Indian exchange timestamp string into (IST_datetime, UTC_datetime)."""
    if not raw_dt or not isinstance(raw_dt, str):
        return None
    cleaned = raw_dt.strip()
    if not cleaned or cleaned in ("-", "NA", "N/A", "null", "None"):
        return None
    formats = (
        "%Y-%m-%dT%H:%M:%S.%f",
        "%Y-%m-%dT%H:%M:%S",
        "%d-%b-%Y %H:%M:%S",
        "%d-%b-%Y %H:%M",
        "%d/%m/%Y %H:%M:%S",
        "%Y-%m-%d %H:%M:%S",
    )
    for fmt in formats:
        try:
            dt = datetime.strptime(cleaned, fmt)
            pub_utc = normalize_to_utc(dt, "Asia/Kolkata")
            return pub_utc.astimezone(IST), pub_utc
        except ValueError:
            continue
    try:
        parsed = datetime.fromisoformat(cleaned.replace("Z", "+00:00"))
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            pub_utc = normalize_to_utc(parsed, "Asia/Kolkata")
        else:
            pub_utc = parsed.astimezone(UTC)
        return pub_utc.astimezone(IST), pub_utc
    except ValueError:
        return None


def _calendar_mapping_issue(
    entity_id: UUID,
    ticker: str,
    exchange: str,
    source_provider: str,
    record_id: str,
    pub_utc: datetime,
    exc: Exception,
) -> tuple[str, IngestionIssue]:
    msg = f"Calendar mapping unavailable for {source_provider} record {record_id}: {exc}"
    return msg, IngestionIssue(
        entity_id=entity_id,
        ticker=ticker,
        exchange=exchange,
        source_provider=source_provider,
        failure_reason="HISTORICAL_COVERAGE_UNAVAILABLE",
        status="PARTIAL",
        message=msg,
        details={"record_id": record_id, "published_at_utc": pub_utc.isoformat()},
    )


def build_bse_attachment_urls(attachment_name: str | None) -> tuple[str | None, str | None]:
    """Return (AttachLive URL, AttachHis URL) for a BSE announcement PDF filename."""
    cleaned = str(attachment_name or "").strip()
    if not cleaned or cleaned == "-":
        return None, None
    return (
        f"https://www.bseindia.com/xml-data/corpfiling/AttachLive/{cleaned}",
        f"https://www.bseindia.com/xml-data/corpfiling/AttachHis/{cleaned}",
    )


def _normalize_optional_url(raw_url: Any) -> str | None:
    if not raw_url or not isinstance(raw_url, str):
        return None
    cleaned = raw_url.strip()
    if not cleaned or cleaned in ("-", "NA", "null", "None"):
        return None
    return cleaned


def _chunk_date_range(start_date: date, end_date: date, max_days: int = 360) -> list[tuple[date, date]]:
    if end_date < start_date:
        return []
    chunks: list[tuple[date, date]] = []
    cursor = start_date
    step = timedelta(days=max_days - 1)
    while cursor <= end_date:
        chunk_end = min(end_date, cursor + step)
        chunks.append((cursor, chunk_end))
        cursor = chunk_end + timedelta(days=1)
    return chunks


def _create_browser_session(timeout_seconds: float) -> _HttpSessionProtocol:
    return cast(_HttpSessionProtocol, cf_requests.Session(impersonate="chrome", timeout=timeout_seconds))


def _get_with_retry(
    session: _HttpSessionProtocol,
    url: str,
    *,
    retry_config: RetryConfig,
    rate_limiter: ConfigurableRateLimiter | TokenBucketRateLimiter,
    params: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    timeout_seconds: float = 30.0,
) -> tuple[_ResponseProtocol, int]:
    def _call() -> _ResponseProtocol:
        resp = session.get(url, params=params, headers=headers, timeout=timeout_seconds)
        if resp.status_code in retry_config.retryable_status_codes:
            retry_after = parse_retry_after(resp.headers.get("Retry-After"))
            raise RetryableHttpError(
                status_code=resp.status_code,
                message=f"HTTP {resp.status_code} from {url}",
                retry_after_seconds=retry_after,
            )
        return resp

    resp, outcome = execute_with_retry(_call, config=retry_config, rate_limiter=rate_limiter)
    return resp, outcome.retries_attempted


def _build_session_or_external(
    external_client: httpx.Client | _HttpSessionProtocol | None,
    timeout_seconds: float,
) -> tuple[_HttpSessionProtocol, bool]:
    if external_client is not None:
        return cast(_HttpSessionProtocol, external_client), False
    return _create_browser_session(timeout_seconds), True


class NseIndiaAdapter:
    """Live NSE India corporate announcements and equity master adapter."""

    provider_name: str = "nse_india"

    def __init__(
        self,
        payload_store: RawPayloadStore,
        rate_limiter: ConfigurableRateLimiter | TokenBucketRateLimiter | None = None,
        retry_config: RetryConfig | None = None,
        timeout_seconds: float = 30.0,
        processing_version: str = "0.1.0",
        http_client: httpx.Client | _HttpSessionProtocol | None = None,
    ) -> None:
        self.payload_store = payload_store
        self.rate_limiter = rate_limiter or ConfigurableRateLimiter(requests_per_second=2.0, burst_capacity=1)
        self.retry_config = retry_config or RetryConfig(max_attempts=3, base_delay_seconds=0.5, max_delay_seconds=15.0)
        self.timeout_seconds = timeout_seconds
        self.processing_version = processing_version
        self._external_client = http_client

    def warm_up_session(self, session: _HttpSessionProtocol) -> int:
        headers = {**DEFAULT_BROWSER_HEADERS, "Accept": "text/html,application/xhtml+xml,*/*"}
        resp, retries = _get_with_retry(
            session,
            NSE_HOME_URL,
            retry_config=self.retry_config,
            rate_limiter=self.rate_limiter,
            headers=headers,
            timeout_seconds=self.timeout_seconds,
        )
        if resp.status_code in (401, 403):
            raise RetryableHttpError(
                status_code=resp.status_code,
                message=f"NSE warm-up returned HTTP {resp.status_code}",
            )
        return retries

    def fetch_equity_master(self) -> dict[str, dict[str, str]]:
        session, close_session = _build_session_or_external(self._external_client, self.timeout_seconds)
        try:
            resp, _ = _get_with_retry(
                session,
                NSE_EQUITY_L_URL,
                retry_config=self.retry_config,
                rate_limiter=self.rate_limiter,
                headers={**DEFAULT_BROWSER_HEADERS, "Referer": f"{NSE_HOME_URL}/"},
                timeout_seconds=self.timeout_seconds,
            )
            if resp.status_code >= 400:
                raise RuntimeError(f"NSE EQUITY_L.csv returned HTTP {resp.status_code}")
            self.payload_store.save_bytes("nse_archives", "EQUITY_L", resp.content, ext="csv")
            rows: dict[str, dict[str, str]] = {}
            for raw_row in csv.DictReader(io.StringIO(resp.text)):
                cleaned = {k.strip(): (v or "").strip() for k, v in raw_row.items() if k}
                symbol = cleaned.get("SYMBOL", "").upper()
                if symbol:
                    rows[symbol] = cleaned
            return rows
        finally:
            if close_session:
                session.close()

    def parse_announcements(
        self,
        payload: Sequence[dict[str, Any]],
        entity_id: UUID,
        nse_symbol: str,
        raw_payload_ref: str,
        payload_sha256: str,
        target_forms: set[str] | None = None,
    ) -> tuple[list[FilingRecord], list[IngestionIssue], list[str]]:
        retrieved_at = datetime.now(UTC)
        filings: list[FilingRecord] = []
        structured_issues: list[IngestionIssue] = []
        issues: list[str] = []
        seen_ids: set[str] = set()

        for idx, item in enumerate(payload):
            ts_pair = (
                parse_indian_timestamp(item.get("exchdisstime"))
                or parse_indian_timestamp(item.get("an_dt"))
                or parse_indian_timestamp(item.get("sort_date"))
            )
            if ts_pair is None:
                msg = f"Rejected NSE announcement at index {idx} ({nse_symbol}): missing/invalid timestamp."
                issues.append(msg)
                structured_issues.append(
                    IngestionIssue(
                        entity_id=entity_id,
                        ticker=nse_symbol,
                        exchange="XNSE",
                        source_provider=self.provider_name,
                        failure_reason="PARSING_FAILURE",
                        status="PARTIAL",
                        message=msg,
                        details={"index": idx, "seq_id": item.get("seq_id")},
                    )
                )
                continue

            local_ist, pub_utc = ts_pair
            seq_id = str(item.get("seq_id") or item.get("dt") or "").strip()
            att_url = _normalize_optional_url(item.get("attchmntFile"))
            if not seq_id:
                seq_id = att_url.rsplit("/", 1)[-1] if att_url else f"idx-{idx}-{pub_utc.strftime('%Y%m%d%H%M%S')}"
            record_id = f"{nse_symbol}:{seq_id}"
            if record_id in seen_ids:
                continue
            seen_ids.add(record_id)

            desc = str(item.get("desc") or "CORPORATE_ANNOUNCEMENT").strip()
            if target_forms is not None and desc not in target_forms:
                continue
            headline = str(item.get("attchmntText") or desc).strip()
            try:
                exec_map = map_to_next_exec_session("XNSE", pub_utc)
            except (LookupError, ValueError) as exc:
                msg, struct_issue = _calendar_mapping_issue(
                    entity_id, nse_symbol, "XNSE", self.provider_name, record_id, pub_utc, exc
                )
                issues.append(msg)
                structured_issues.append(struct_issue)
                continue

            doc_meta = {
                "source_published_at_ist": local_ist.isoformat(),
                "an_dt": item.get("an_dt"),
                "exchdisstime": item.get("exchdisstime"),
                "has_xbrl": bool(item.get("hasXbrl", False)),
                "attachment_url": att_url,
                "attachment_size": item.get("attFileSize") or item.get("fileSize"),
                "voice_url": _normalize_optional_url(item.get("voiceUrl")),
                "sm_isin": item.get("sm_isin"),
                "sm_name": item.get("sm_name"),
            }

            filings.append(
                FilingRecord(
                    entity_id=entity_id,
                    market="IN",
                    exchange="XNSE",
                    filing_type=desc,
                    headline=headline,
                    reporting_period_end=None,
                    source_published_at=local_ist,
                    source_timezone="Asia/Kolkata",
                    published_at_utc=pub_utc,
                    next_exec_session_open_utc=exec_map.next_exec_session_open_utc,
                    next_exec_session_date=exec_map.next_exec_session_date,
                    calendar_version=exec_map.calendar_version,
                    calendar_session_id=exec_map.session_id,
                    source_provider=self.provider_name,
                    source_record_id=record_id,
                    source_url=att_url,
                    retrieved_at=retrieved_at,
                    raw_payload_reference=raw_payload_ref,
                    payload_sha256=payload_sha256,
                    processing_version=self.processing_version,
                    ingestion_status="VERIFIED",
                    document_metadata=doc_meta,
                )
            )

        return filings, structured_issues, issues

    def fetch_filings(
        self,
        target: EntityTarget,
        start_date: date,
        end_date: date,
        target_forms: set[str] | None = None,
    ) -> ProviderFetchResult:
        if target.ticker.startswith("^") or target.entity_type != "EQUITY":
            msg = f"NSE corporate announcements require an EQUITY ticker; unsupported identifier {target.ticker!r}."
            return ProviderFetchResult(
                provider=self.provider_name,
                status="FAILED",
                structured_issues=[
                    IngestionIssue(
                        entity_id=target.entity_id,
                        ticker=target.ticker,
                        exchange=target.exchange,
                        source_provider=self.provider_name,
                        failure_reason="UNSUPPORTED_IDENTIFIER",
                        status="FAILED",
                        message=msg,
                    )
                ],
                issues=[msg],
            )

        session, close_session = _build_session_or_external(self._external_client, self.timeout_seconds)
        retries_total = 0
        try:
            try:
                retries_total += self.warm_up_session(session)
            except RetryableHttpError as exc:
                msg = f"NSE session warm-up blocked (HTTP {exc.status_code}) for {target.ticker}."
                return ProviderFetchResult(
                    provider=self.provider_name,
                    status="BLOCKED",
                    structured_issues=[
                        IngestionIssue(
                            entity_id=target.entity_id,
                            ticker=target.ticker,
                            exchange="XNSE",
                            source_provider=self.provider_name,
                            failure_reason="SOURCE_INACCESSIBLE",
                            status="BLOCKED",
                            http_status=exc.status_code,
                            source_url=NSE_HOME_URL,
                            message=msg,
                        )
                    ],
                    issues=[msg],
                    retries_attempted=retries_total,
                )

            params = {
                "index": "equities",
                "symbol": target.ticker,
                "from_date": start_date.strftime("%d-%m-%Y"),
                "to_date": end_date.strftime("%d-%m-%Y"),
            }
            headers = {**DEFAULT_BROWSER_HEADERS, "Referer": f"{NSE_HOME_URL}/"}
            resp, r_count = _get_with_retry(
                session,
                NSE_ANNOUNCEMENTS_URL,
                retry_config=self.retry_config,
                rate_limiter=self.rate_limiter,
                params=params,
                headers=headers,
                timeout_seconds=self.timeout_seconds,
            )
            retries_total += r_count

            if resp.status_code in (401, 403, 429):
                msg = f"NSE announcements API blocked/rate-limited (HTTP {resp.status_code}) for {target.ticker}."
                return ProviderFetchResult(
                    provider=self.provider_name,
                    status="BLOCKED",
                    structured_issues=[
                        IngestionIssue(
                            entity_id=target.entity_id,
                            ticker=target.ticker,
                            exchange="XNSE",
                            source_provider=self.provider_name,
                            failure_reason="SOURCE_INACCESSIBLE",
                            status="BLOCKED",
                            http_status=resp.status_code,
                            source_url=NSE_ANNOUNCEMENTS_URL,
                            message=msg,
                        )
                    ],
                    issues=[msg],
                    retries_attempted=retries_total,
                )
            if resp.status_code >= 400:
                msg = f"NSE announcements API HTTP {resp.status_code} for {target.ticker}."
                return ProviderFetchResult(
                    provider=self.provider_name,
                    status="FAILED",
                    structured_issues=[
                        IngestionIssue(
                            entity_id=target.entity_id,
                            ticker=target.ticker,
                            exchange="XNSE",
                            source_provider=self.provider_name,
                            failure_reason="SOURCE_INACCESSIBLE",
                            status="FAILED",
                            http_status=resp.status_code,
                            source_url=NSE_ANNOUNCEMENTS_URL,
                            message=msg,
                        )
                    ],
                    issues=[msg],
                    retries_attempted=retries_total,
                )

            payload = resp.json()
            if not isinstance(payload, list):
                msg = f"Unexpected NSE payload type {type(payload).__name__} for {target.ticker}."
                return ProviderFetchResult(
                    provider=self.provider_name,
                    status="FAILED",
                    structured_issues=[
                        IngestionIssue(
                            entity_id=target.entity_id,
                            ticker=target.ticker,
                            exchange="XNSE",
                            source_provider=self.provider_name,
                            failure_reason="PARSING_FAILURE",
                            status="FAILED",
                            message=msg,
                        )
                    ],
                    issues=[msg],
                    retries_attempted=retries_total,
                )

            raw_ref, sha = self.payload_store.save_json("nse_india", f"ann_{target.ticker}", payload)
            filings, structured_issues, issues = self.parse_announcements(
                payload=payload,
                entity_id=target.entity_id,
                nse_symbol=target.ticker,
                raw_payload_ref=raw_ref,
                payload_sha256=sha,
                target_forms=target_forms,
            )

            if not filings and not structured_issues:
                msg = f"No NSE corporate announcements found for {target.ticker} in [{start_date}, {end_date}]."
                structured_issues.append(
                    IngestionIssue(
                        entity_id=target.entity_id,
                        ticker=target.ticker,
                        exchange="XNSE",
                        source_provider=self.provider_name,
                        failure_reason="NO_SOURCE_RECORD",
                        status="OK",
                        message=msg,
                    )
                )

            status: WorkerStatus = "PARTIAL" if issues else "OK"
            return ProviderFetchResult(
                provider=self.provider_name,
                status=status,
                filings=list(filings),
                structured_issues=structured_issues,
                issues=issues,
                retries_attempted=retries_total,
                metadata={"symbol": target.ticker, "raw_rows": len(payload)},
            )
        except Exception as exc:
            msg = f"NSE announcements fetch failed for {target.ticker}: {exc}"
            return ProviderFetchResult(
                provider=self.provider_name,
                status="FAILED",
                structured_issues=[
                    IngestionIssue(
                        entity_id=target.entity_id,
                        ticker=target.ticker,
                        exchange="XNSE",
                        source_provider=self.provider_name,
                        failure_reason="SOURCE_INACCESSIBLE",
                        status="FAILED",
                        source_url=NSE_ANNOUNCEMENTS_URL,
                        message=msg,
                    )
                ],
                issues=[msg],
                retries_attempted=retries_total,
            )
        finally:
            if close_session:
                session.close()


class BseIndiaAdapter:
    """Live BSE India scrip-code resolution and paginated corporate announcements adapter."""

    provider_name: str = "bse_india"

    def __init__(
        self,
        payload_store: RawPayloadStore,
        rate_limiter: ConfigurableRateLimiter | TokenBucketRateLimiter | None = None,
        retry_config: RetryConfig | None = None,
        timeout_seconds: float = 30.0,
        processing_version: str = "0.1.0",
        http_client: httpx.Client | _HttpSessionProtocol | None = None,
        max_pages_per_chunk: int = 50,
    ) -> None:
        self.payload_store = payload_store
        self.rate_limiter = rate_limiter or ConfigurableRateLimiter(requests_per_second=2.0, burst_capacity=1)
        self.retry_config = retry_config or RetryConfig(max_attempts=3, base_delay_seconds=0.5, max_delay_seconds=15.0)
        self.timeout_seconds = timeout_seconds
        self.processing_version = processing_version
        self._external_client = http_client
        self.max_pages_per_chunk = max_pages_per_chunk
        self._scrip_by_isin: dict[str, dict[str, Any]] = {}
        self._scrip_by_symbol: dict[str, dict[str, Any]] = {}
        self._master_loaded = False

    def _bse_headers(self) -> dict[str, str]:
        return {
            **DEFAULT_BROWSER_HEADERS,
            "Referer": BSE_HOME_URL,
            "Origin": "https://www.bseindia.com",
        }

    def warm_up_session(self, session: _HttpSessionProtocol) -> int:
        resp, retries = _get_with_retry(
            session,
            BSE_HOME_URL,
            retry_config=self.retry_config,
            rate_limiter=self.rate_limiter,
            headers={**DEFAULT_BROWSER_HEADERS, "Accept": "text/html,application/xhtml+xml,*/*"},
            timeout_seconds=self.timeout_seconds,
        )
        if resp.status_code in (401, 403):
            raise RetryableHttpError(
                status_code=resp.status_code,
                message=f"BSE warm-up returned HTTP {resp.status_code}",
            )
        return retries

    def load_scrip_master(
        self,
        statuses: tuple[str, ...] = ("Active", "Suspended", "Delisted"),
        force_refresh: bool = False,
    ) -> dict[str, dict[str, Any]]:
        if self._master_loaded and not force_refresh:
            return self._scrip_by_symbol

        session, close_session = _build_session_or_external(self._external_client, self.timeout_seconds)
        try:
            self.warm_up_session(session)
            by_isin: dict[str, dict[str, Any]] = {}
            by_symbol: dict[str, dict[str, Any]] = {}
            for st in statuses:
                resp, _ = _get_with_retry(
                    session,
                    BSE_SCRIP_LIST_URL,
                    retry_config=self.retry_config,
                    rate_limiter=self.rate_limiter,
                    params={
                        "Group": "",
                        "Scripcode": "",
                        "industry": "",
                        "segment": "Equity",
                        "status": st,
                    },
                    headers=self._bse_headers(),
                    timeout_seconds=self.timeout_seconds,
                )
                if resp.status_code >= 400:
                    continue
                rows = resp.json()
                if not isinstance(rows, list):
                    continue
                self.payload_store.save_json("bse_india", f"scrip_master_{st.lower()}", rows)
                for row in rows:
                    if not isinstance(row, dict):
                        continue
                    scrip_cd = str(row.get("SCRIP_CD") or "").strip()
                    if not scrip_cd:
                        continue
                    isin = str(row.get("ISIN_NUMBER") or "").strip().upper()
                    sym = str(row.get("scrip_id") or "").strip().upper()
                    if isin and isin not in by_isin:
                        by_isin[isin] = row
                    if sym and sym not in by_symbol:
                        by_symbol[sym] = row
            self._scrip_by_isin = by_isin
            self._scrip_by_symbol = by_symbol
            self._master_loaded = True
            return self._scrip_by_symbol
        finally:
            if close_session:
                session.close()

    def resolve_scrip_code(self, target: EntityTarget) -> tuple[str | None, dict[str, Any] | None]:
        if target.bse_scrip_code and target.bse_scrip_code.strip():
            return target.bse_scrip_code.strip(), None
        if target.ticker.startswith("^") or target.entity_type != "EQUITY":
            return None, None
        if not self._master_loaded:
            self.load_scrip_master()
        if target.isin:
            match = self._scrip_by_isin.get(target.isin.strip().upper())
            if match is not None:
                return str(match["SCRIP_CD"]).strip(), match
        match = self._scrip_by_symbol.get(target.ticker.strip().upper())
        if match is not None:
            return str(match["SCRIP_CD"]).strip(), match
        return None, None

    def parse_announcements(
        self,
        payload: dict[str, Any],
        entity_id: UUID,
        scrip_code: str,
        raw_payload_ref: str,
        payload_sha256: str,
        target_forms: set[str] | None = None,
        retrieved_at: datetime | None = None,
    ) -> tuple[list[FilingRecord], list[IngestionIssue], list[str]]:
        rows = payload.get("Table", [])
        now_utc = retrieved_at or datetime.now(UTC)
        filings: list[FilingRecord] = []
        structured_issues: list[IngestionIssue] = []
        issues: list[str] = []
        seen_ids: set[str] = set()

        for idx, item in enumerate(rows):
            news_id = str(item.get("NEWSID") or "").strip()
            ts_pair = (
                parse_indian_timestamp(item.get("DissemDT"))
                or parse_indian_timestamp(item.get("NEWS_DT"))
                or parse_indian_timestamp(item.get("DT_TM"))
                or parse_indian_timestamp(item.get("News_submission_dt"))
            )
            if not news_id or ts_pair is None:
                msg = f"Rejected BSE announcement at index {idx} (scrip={scrip_code}): invalid NEWS_DT/NEWSID."
                issues.append(msg)
                structured_issues.append(
                    IngestionIssue(
                        entity_id=entity_id,
                        ticker=scrip_code,
                        exchange="XBOM",
                        source_provider=self.provider_name,
                        failure_reason="PARSING_FAILURE",
                        status="PARTIAL",
                        message=msg,
                        details={"index": idx, "news_id": news_id or None},
                    )
                )
                continue

            record_id = f"{scrip_code}:{news_id}"
            if record_id in seen_ids:
                continue
            seen_ids.add(record_id)

            local_ist, pub_utc = ts_pair
            category = str(item.get("CATEGORYNAME") or "CORPORATE_ANNOUNCEMENT").strip()
            if target_forms is not None and category not in target_forms:
                continue
            try:
                exec_map = map_to_next_exec_session("XBOM", pub_utc)
            except (LookupError, ValueError) as exc:
                msg, struct_issue = _calendar_mapping_issue(
                    entity_id, scrip_code, "XBOM", self.provider_name, record_id, pub_utc, exc
                )
                issues.append(msg)
                structured_issues.append(struct_issue)
                continue
            headline = str(item.get("HEADLINE") or item.get("NEWSSUB") or category).strip()
            live_url, his_url = build_bse_attachment_urls(item.get("ATTACHMENTNAME"))
            primary_url = live_url if (now_utc - pub_utc).days <= 90 else his_url

            doc_meta = {
                "source_published_at_ist": local_ist.isoformat(),
                "xml_name": item.get("XML_NAME"),
                "subcatname": item.get("SUBCATNAME"),
                "news_submission_dt": item.get("News_submission_dt"),
                "dissem_dt": item.get("DissemDT"),
                "attach_live_url": live_url,
                "attach_his_url": his_url,
                "nsurl": _normalize_optional_url(item.get("NSURL")),
                "attachment_size": item.get("Fld_Attachsize"),
            }

            filings.append(
                FilingRecord(
                    entity_id=entity_id,
                    market="IN",
                    exchange="XBOM",
                    filing_type=category,
                    headline=headline,
                    reporting_period_end=None,
                    source_published_at=local_ist,
                    source_timezone="Asia/Kolkata",
                    published_at_utc=pub_utc,
                    next_exec_session_open_utc=exec_map.next_exec_session_open_utc,
                    next_exec_session_date=exec_map.next_exec_session_date,
                    calendar_version=exec_map.calendar_version,
                    calendar_session_id=exec_map.session_id,
                    source_provider=self.provider_name,
                    source_record_id=record_id,
                    source_url=primary_url,
                    retrieved_at=now_utc,
                    raw_payload_reference=raw_payload_ref,
                    payload_sha256=payload_sha256,
                    processing_version=self.processing_version,
                    ingestion_status="VERIFIED",
                    document_metadata=doc_meta,
                )
            )
        return filings, structured_issues, issues

    def fetch_filings(
        self,
        target: EntityTarget,
        start_date: date,
        end_date: date,
        target_forms: set[str] | None = None,
    ) -> ProviderFetchResult:
        if target.ticker.startswith("^") or target.entity_type != "EQUITY":
            msg = f"BSE announcements require an EQUITY target; unsupported identifier {target.ticker!r}."
            return ProviderFetchResult(
                provider=self.provider_name,
                status="FAILED",
                structured_issues=[
                    IngestionIssue(
                        entity_id=target.entity_id,
                        ticker=target.ticker,
                        exchange=target.exchange,
                        source_provider=self.provider_name,
                        failure_reason="UNSUPPORTED_IDENTIFIER",
                        status="FAILED",
                        message=msg,
                    )
                ],
                issues=[msg],
            )

        try:
            scrip_code, resolved_meta = self.resolve_scrip_code(target)
        except Exception as exc:
            msg = f"BSE scrip-code resolution failed for {target.ticker}: {exc}"
            return ProviderFetchResult(
                provider=self.provider_name,
                status="FAILED",
                structured_issues=[
                    IngestionIssue(
                        entity_id=target.entity_id,
                        ticker=target.ticker,
                        exchange="XBOM",
                        source_provider=self.provider_name,
                        failure_reason="SOURCE_INACCESSIBLE",
                        status="FAILED",
                        source_url=BSE_SCRIP_LIST_URL,
                        message=msg,
                    )
                ],
                issues=[msg],
            )

        if not scrip_code:
            msg = f"Unable to resolve BSE scrip code for {target.ticker} (ISIN={target.isin})."
            return ProviderFetchResult(
                provider=self.provider_name,
                status="FAILED",
                structured_issues=[
                    IngestionIssue(
                        entity_id=target.entity_id,
                        ticker=target.ticker,
                        exchange="XBOM",
                        source_provider=self.provider_name,
                        failure_reason="UNSUPPORTED_IDENTIFIER",
                        status="FAILED",
                        message=msg,
                    )
                ],
                issues=[msg],
            )

        session, close_session = _build_session_or_external(self._external_client, self.timeout_seconds)
        retries_total = 0
        all_filings: list[IngestedFiling] = []
        seen_record_ids: set[str] = set()
        all_structured_issues: list[IngestionIssue] = []
        all_issues: list[str] = []

        try:
            try:
                retries_total += self.warm_up_session(session)
            except RetryableHttpError as exc:
                msg = f"BSE session warm-up blocked (HTTP {exc.status_code}) for scrip {scrip_code}."
                return ProviderFetchResult(
                    provider=self.provider_name,
                    status="BLOCKED",
                    structured_issues=[
                        IngestionIssue(
                            entity_id=target.entity_id,
                            ticker=target.ticker,
                            exchange="XBOM",
                            source_provider=self.provider_name,
                            failure_reason="SOURCE_INACCESSIBLE",
                            status="BLOCKED",
                            http_status=exc.status_code,
                            source_url=BSE_HOME_URL,
                            message=msg,
                        )
                    ],
                    issues=[msg],
                    retries_attempted=retries_total,
                )

            for chunk_start, chunk_end in _chunk_date_range(start_date, end_date, max_days=360):
                page = 1
                total_rows: int | None = None
                fetched_in_chunk = 0
                while page <= self.max_pages_per_chunk:
                    params = {
                        "pageno": str(page),
                        "strCat": "-1",
                        "strPrevDate": chunk_start.strftime("%Y%m%d"),
                        "strScrip": scrip_code,
                        "strSearch": "P",
                        "strToDate": chunk_end.strftime("%Y%m%d"),
                        "strType": "C",
                    }
                    resp, r_count = _get_with_retry(
                        session,
                        BSE_ANNOUNCEMENTS_URL,
                        retry_config=self.retry_config,
                        rate_limiter=self.rate_limiter,
                        params=params,
                        headers=self._bse_headers(),
                        timeout_seconds=self.timeout_seconds,
                    )
                    retries_total += r_count

                    if resp.status_code in (401, 403, 429):
                        msg = f"BSE API blocked/rate-limited (HTTP {resp.status_code}) for scrip {scrip_code}."
                        return ProviderFetchResult(
                            provider=self.provider_name,
                            status="BLOCKED",
                            filings=all_filings,
                            structured_issues=[
                                *all_structured_issues,
                                IngestionIssue(
                                    entity_id=target.entity_id,
                                    ticker=target.ticker,
                                    exchange="XBOM",
                                    source_provider=self.provider_name,
                                    failure_reason="SOURCE_INACCESSIBLE",
                                    status="BLOCKED",
                                    http_status=resp.status_code,
                                    source_url=BSE_ANNOUNCEMENTS_URL,
                                    message=msg,
                                ),
                            ],
                            issues=[*all_issues, msg],
                            retries_attempted=retries_total,
                        )

                    if resp.status_code >= 400:
                        msg = f"BSE API HTTP {resp.status_code} for scrip {scrip_code} [{chunk_start}, {chunk_end}]."
                        all_issues.append(msg)
                        all_structured_issues.append(
                            IngestionIssue(
                                entity_id=target.entity_id,
                                ticker=target.ticker,
                                exchange="XBOM",
                                source_provider=self.provider_name,
                                failure_reason="SOURCE_INACCESSIBLE",
                                status="FAILED",
                                http_status=resp.status_code,
                                source_url=BSE_ANNOUNCEMENTS_URL,
                                message=msg,
                            )
                        )
                        break

                    payload = resp.json()
                    raw_ref, sha = self.payload_store.save_json(
                        "bse_india",
                        f"ann_{scrip_code}_{chunk_start.strftime('%Y%m%d')}_p{page}",
                        payload,
                    )
                    rows = payload.get("Table", [])
                    if total_rows is None:
                        table1 = payload.get("Table1") or []
                        if table1 and isinstance(table1[0], dict) and table1[0].get("ROWCNT") is not None:
                            total_rows = int(table1[0]["ROWCNT"])

                    parsed_filings, parsed_struct_issues, parsed_issues = self.parse_announcements(
                        payload=payload,
                        entity_id=target.entity_id,
                        scrip_code=scrip_code,
                        raw_payload_ref=raw_ref,
                        payload_sha256=sha,
                        target_forms=target_forms,
                    )
                    for pf in parsed_filings:
                        if pf.source_record_id not in seen_record_ids:
                            seen_record_ids.add(pf.source_record_id)
                            all_filings.append(pf)
                    all_structured_issues.extend(parsed_struct_issues)
                    all_issues.extend(parsed_issues)

                    fetched_in_chunk += len(rows)
                    if not rows or (total_rows is not None and fetched_in_chunk >= total_rows):
                        break
                    page += 1

            if not all_filings and not all_structured_issues:
                msg = (
                    f"No BSE corporate announcements found for {target.ticker} (scrip={scrip_code}) "
                    f"in [{start_date}, {end_date}]."
                )
                all_structured_issues.append(
                    IngestionIssue(
                        entity_id=target.entity_id,
                        ticker=target.ticker,
                        exchange="XBOM",
                        source_provider=self.provider_name,
                        failure_reason="NO_SOURCE_RECORD",
                        status="OK",
                        message=msg,
                    )
                )

            has_failure = any(i.status == "FAILED" for i in all_structured_issues)
            status: WorkerStatus = (
                "FAILED" if (has_failure and not all_filings) else ("PARTIAL" if all_issues else "OK")
            )
            return ProviderFetchResult(
                provider=self.provider_name,
                status=status,
                filings=all_filings,
                structured_issues=all_structured_issues,
                issues=all_issues,
                retries_attempted=retries_total,
                metadata={
                    "scrip_code": scrip_code,
                    "resolved_from_master": resolved_meta is not None,
                    "bse_status": resolved_meta.get("Status") if resolved_meta else None,
                },
            )
        except Exception as exc:
            msg = f"BSE fetch failed for scrip {scrip_code}: {exc}"
            return ProviderFetchResult(
                provider=self.provider_name,
                status="FAILED",
                filings=all_filings,
                structured_issues=[
                    *all_structured_issues,
                    IngestionIssue(
                        entity_id=target.entity_id,
                        ticker=target.ticker,
                        exchange="XBOM",
                        source_provider=self.provider_name,
                        failure_reason="SOURCE_INACCESSIBLE",
                        status="FAILED",
                        source_url=BSE_ANNOUNCEMENTS_URL,
                        message=msg,
                    ),
                ],
                issues=[*all_issues, msg],
                retries_attempted=retries_total,
            )
        finally:
            if close_session:
                session.close()


class DalalOsProviderAdapter:
    """Isolated adapter for the DalalOS REST API (https://mcp.dalalos.in/v1)."""

    provider_name: str = "dalalos"

    def __init__(
        self,
        payload_store: RawPayloadStore,
        api_key: str | None = None,
        base_url: str = DALALOS_API_BASE_URL,
        rate_limiter: ConfigurableRateLimiter | TokenBucketRateLimiter | None = None,
        retry_config: RetryConfig | None = None,
        timeout_seconds: float = 30.0,
        processing_version: str = "0.1.0",
        http_client: httpx.Client | _HttpSessionProtocol | None = None,
    ) -> None:
        self.payload_store = payload_store
        self.api_key = api_key if api_key is not None else os.environ.get("DALALOS_API_KEY")
        self.base_url = base_url.rstrip("/")
        self.rate_limiter = rate_limiter or ConfigurableRateLimiter(requests_per_second=2.0, burst_capacity=1)
        self.retry_config = retry_config or RetryConfig(max_attempts=3, base_delay_seconds=0.5, max_delay_seconds=10.0)
        self.timeout_seconds = timeout_seconds
        self.processing_version = processing_version
        self._external_client = http_client

    def describe_capabilities(self) -> dict[str, Any]:
        return {
            "provider": self.provider_name,
            "pypi_package": "dalalos",
            "pypi_version": "0.1.0",
            "installed_in_venv": False,
            "base_url": self.base_url,
            "api_key_configured": bool(self.api_key),
            "limitation_summary": DALALOS_LIMITATION_SUMMARY,
        }

    def fetch_filings(
        self,
        target: EntityTarget,
        start_date: date,
        end_date: date,
        target_forms: set[str] | None = None,
    ) -> ProviderFetchResult:
        if target.ticker.startswith("^") or target.entity_type != "EQUITY":
            msg = f"DalalOS events require an EQUITY identifier; unsupported identifier {target.ticker!r}."
            return ProviderFetchResult(
                provider=self.provider_name,
                status="FAILED",
                structured_issues=[
                    IngestionIssue(
                        entity_id=target.entity_id,
                        ticker=target.ticker,
                        exchange=target.exchange,
                        source_provider=self.provider_name,
                        failure_reason="UNSUPPORTED_IDENTIFIER",
                        status="FAILED",
                        message=msg,
                    )
                ],
                issues=[msg],
                metadata=self.describe_capabilities(),
            )

        if not self.api_key and self._external_client is None:
            msg = (
                "DALALOS_API_KEY is not configured; DalalOS REST API (https://mcp.dalalos.in/v1) "
                "requires authentication and is credit-metered."
            )
            return ProviderFetchResult(
                provider=self.provider_name,
                status="BLOCKED",
                structured_issues=[
                    IngestionIssue(
                        entity_id=target.entity_id,
                        ticker=target.ticker,
                        exchange=target.exchange,
                        source_provider=self.provider_name,
                        failure_reason="SOURCE_INACCESSIBLE",
                        status="BLOCKED",
                        http_status=401,
                        source_url=self.base_url,
                        message=msg,
                    )
                ],
                issues=[msg],
                metadata=self.describe_capabilities(),
            )

        query_id = target.isin or target.bse_scrip_code or target.ticker
        session, close_session = (
            (cast(_HttpSessionProtocol, self._external_client), False)
            if self._external_client is not None
            else (cast(_HttpSessionProtocol, httpx.Client(timeout=self.timeout_seconds)), True)
        )
        all_filings: list[IngestedFiling] = []
        structured_issues: list[IngestionIssue] = []
        issues: list[str] = []
        retries_total = 0
        cursor: str | None = None
        seen_ids: set[str] = set()
        retrieved_at = datetime.now(UTC)

        try:
            for page in range(1, 21):
                params: dict[str, Any] = {
                    "from": start_date.isoformat(),
                    "to": end_date.isoformat(),
                    "limit": 100,
                }
                if cursor is not None:
                    params["cursor"] = cursor
                headers = {"Accept": "application/json"}
                if self.api_key:
                    headers["Authorization"] = f"Bearer {self.api_key}"
                url = f"{self.base_url}/stocks/{query_id}/events"
                resp, r_count = _get_with_retry(
                    session,
                    url,
                    retry_config=self.retry_config,
                    rate_limiter=self.rate_limiter,
                    params=params,
                    headers=headers,
                    timeout_seconds=self.timeout_seconds,
                )
                retries_total += r_count

                if resp.status_code in (401, 402, 403, 429):
                    msg = f"DalalOS API blocked/unauthorized (HTTP {resp.status_code}) for {query_id}."
                    return ProviderFetchResult(
                        provider=self.provider_name,
                        status="BLOCKED",
                        filings=all_filings,
                        structured_issues=[
                            *structured_issues,
                            IngestionIssue(
                                entity_id=target.entity_id,
                                ticker=target.ticker,
                                exchange=target.exchange,
                                source_provider=self.provider_name,
                                failure_reason="SOURCE_INACCESSIBLE",
                                status="BLOCKED",
                                http_status=resp.status_code,
                                source_url=url,
                                message=msg,
                            ),
                        ],
                        issues=[*issues, msg],
                        retries_attempted=retries_total,
                        metadata=self.describe_capabilities(),
                    )
                if resp.status_code == 404:
                    msg = f"DalalOS returned HTTP 404 not_found for {query_id}."
                    structured_issues.append(
                        IngestionIssue(
                            entity_id=target.entity_id,
                            ticker=target.ticker,
                            exchange=target.exchange,
                            source_provider=self.provider_name,
                            failure_reason="NO_SOURCE_RECORD",
                            status="OK",
                            http_status=404,
                            source_url=url,
                            message=msg,
                        )
                    )
                    break
                if resp.status_code >= 400:
                    msg = f"DalalOS API HTTP {resp.status_code} for {query_id}."
                    return ProviderFetchResult(
                        provider=self.provider_name,
                        status="FAILED",
                        structured_issues=[
                            IngestionIssue(
                                entity_id=target.entity_id,
                                ticker=target.ticker,
                                exchange=target.exchange,
                                source_provider=self.provider_name,
                                failure_reason="SOURCE_INACCESSIBLE",
                                status="FAILED",
                                http_status=resp.status_code,
                                source_url=url,
                                message=msg,
                            )
                        ],
                        issues=[msg],
                        retries_attempted=retries_total,
                        metadata=self.describe_capabilities(),
                    )

                payload = resp.json()
                raw_ref, sha = self.payload_store.save_json("dalalos", f"events_{query_id}_p{page}", payload)
                events = payload.get("data", {}).get("events", [])
                for idx, item in enumerate(events):
                    ts_pair = parse_indian_timestamp(item.get("filed_at") or item.get("disseminated_at"))
                    if ts_pair is None:
                        msg = f"Rejected DalalOS event at index {idx} ({query_id}): missing/invalid filed_at."
                        issues.append(msg)
                        structured_issues.append(
                            IngestionIssue(
                                entity_id=target.entity_id,
                                ticker=target.ticker,
                                exchange="XBOM",
                                source_provider=self.provider_name,
                                failure_reason="PARSING_FAILURE",
                                status="PARTIAL",
                                message=msg,
                            )
                        )
                        continue
                    local_ist, pub_utc = ts_pair
                    cat = str(item.get("category") or "CORPORATE_ANNOUNCEMENT").strip()
                    if target_forms is not None and cat not in target_forms:
                        continue
                    rec_key = str(item.get("id") or f"{query_id}-{page}-{idx}").strip()
                    rec_id = f"dalalos:{rec_key}"
                    if rec_id in seen_ids:
                        continue
                    seen_ids.add(rec_id)
                    try:
                        exec_map = map_to_next_exec_session("XBOM", pub_utc)
                    except (LookupError, ValueError) as exc:
                        msg, struct_issue = _calendar_mapping_issue(
                            target.entity_id, target.ticker, "XBOM", self.provider_name, rec_id, pub_utc, exc
                        )
                        issues.append(msg)
                        structured_issues.append(struct_issue)
                        continue
                    all_filings.append(
                        FilingRecord(
                            entity_id=target.entity_id,
                            market="IN",
                            exchange="XBOM",
                            filing_type=cat,
                            headline=str(item.get("subject") or cat).strip(),
                            reporting_period_end=None,
                            source_published_at=local_ist,
                            source_timezone="Asia/Kolkata",
                            published_at_utc=pub_utc,
                            next_exec_session_open_utc=exec_map.next_exec_session_open_utc,
                            next_exec_session_date=exec_map.next_exec_session_date,
                            calendar_version=exec_map.calendar_version,
                            calendar_session_id=exec_map.session_id,
                            source_provider=self.provider_name,
                            source_record_id=rec_id,
                            source_url=_normalize_optional_url(item.get("source_url") or item.get("pdf_url")),
                            retrieved_at=retrieved_at,
                            raw_payload_reference=raw_ref,
                            payload_sha256=sha,
                            processing_version=self.processing_version,
                            ingestion_status="VERIFIED",
                            document_metadata={
                                "source_published_at_ist": local_ist.isoformat(),
                                "dalalos_source": payload.get("source"),
                                "dalalos_as_of": payload.get("as_of"),
                            },
                        )
                    )

                next_cursor = payload.get("meta", {}).get("next_cursor")
                if not next_cursor:
                    break
                cursor = str(next_cursor)

            return ProviderFetchResult(
                provider=self.provider_name,
                status="PARTIAL" if issues else "OK",
                filings=all_filings,
                structured_issues=structured_issues,
                issues=issues,
                retries_attempted=retries_total,
                metadata=self.describe_capabilities(),
            )
        except Exception as exc:
            msg = f"DalalOS fetch failed for {query_id}: {exc}"
            return ProviderFetchResult(
                provider=self.provider_name,
                status="FAILED",
                structured_issues=[
                    IngestionIssue(
                        entity_id=target.entity_id,
                        ticker=target.ticker,
                        exchange=target.exchange,
                        source_provider=self.provider_name,
                        failure_reason="SOURCE_INACCESSIBLE",
                        status="FAILED",
                        source_url=self.base_url,
                        message=msg,
                    )
                ],
                issues=[msg],
                retries_attempted=retries_total,
                metadata=self.describe_capabilities(),
            )
        finally:
            if close_session:
                session.close()


class IndiaMarketWorker:
    """Coordinating India Market worker combining NSE, BSE, Yahoo Finance, and isolated DalalOS adapters."""

    worker_name: str = "india_market_worker"
    market: Literal["US", "IN"] = "IN"

    def __init__(
        self,
        payload_store: RawPayloadStore,
        price_provider: PriceProvider | None = None,
        rate_limit_rps: float = 2.0,
        timeout_seconds: float = 30.0,
        processing_version: str = "0.1.0",
        http_client: httpx.Client | _HttpSessionProtocol | None = None,
        nse_adapter: NseIndiaAdapter | None = None,
        bse_adapter: BseIndiaAdapter | None = None,
        dalalos_adapter: DalalOsProviderAdapter | None = None,
    ) -> None:
        self.payload_store = payload_store
        self.price_provider: PriceProvider = price_provider or YahooFinancePriceProvider(
            payload_store,
            processing_version=processing_version,
        )
        self.rate_limiter = TokenBucketRateLimiter(rate_limit_rps)
        self.configurable_rate_limiter = ConfigurableRateLimiter(requests_per_second=rate_limit_rps, burst_capacity=1)
        self.timeout_seconds = timeout_seconds
        self.processing_version = processing_version
        self._external_client = http_client

        self.nse_adapter = nse_adapter or NseIndiaAdapter(
            payload_store=payload_store,
            rate_limiter=self.configurable_rate_limiter,
            timeout_seconds=timeout_seconds,
            processing_version=processing_version,
            http_client=http_client,
        )
        self.bse_adapter = bse_adapter or BseIndiaAdapter(
            payload_store=payload_store,
            rate_limiter=self.configurable_rate_limiter,
            timeout_seconds=timeout_seconds,
            processing_version=processing_version,
            http_client=http_client,
        )
        self.dalalos_adapter = dalalos_adapter or DalalOsProviderAdapter(
            payload_store=payload_store,
            rate_limiter=self.configurable_rate_limiter,
            timeout_seconds=timeout_seconds,
            processing_version=processing_version,
        )

    def parse_bse_announcements(
        self,
        payload: dict[str, Any],
        entity_id: UUID,
        scrip_code: str,
        raw_payload_ref: str,
        payload_sha256: str,
    ) -> tuple[list[IngestedFiling], list[str]]:
        filings, _structured, issues = self.bse_adapter.parse_announcements(
            payload=payload,
            entity_id=entity_id,
            scrip_code=scrip_code,
            raw_payload_ref=raw_payload_ref,
            payload_sha256=payload_sha256,
        )
        return list(filings), issues

    def parse_nse_announcements(
        self,
        payload: list[dict[str, Any]],
        entity_id: UUID,
        nse_symbol: str,
        raw_payload_ref: str,
        payload_sha256: str,
    ) -> tuple[list[IngestedFiling], list[str]]:
        filings, _structured, issues = self.nse_adapter.parse_announcements(
            payload=payload,
            entity_id=entity_id,
            nse_symbol=nse_symbol,
            raw_payload_ref=raw_payload_ref,
            payload_sha256=payload_sha256,
        )
        return list(filings), issues

    def fetch_bse_announcements(
        self,
        entity_id: UUID,
        scrip_code: str,
        start_date: date,
        end_date: date,
    ) -> tuple[list[IngestedFiling], IngestionResult]:
        target = EntityTarget(
            entity_id=entity_id,
            market="IN",
            exchange="XBOM",
            ticker=scrip_code,
            bse_scrip_code=scrip_code,
            currency="INR",
        )
        res = self.bse_adapter.fetch_filings(target, start_date, end_date)
        return (
            res.filings,
            IngestionResult(
                provider="bse_india",
                status=res.status,
                filings_ingested=len(res.filings),
                issues=res.issues,
            ),
        )

    def fetch_nse_announcements(
        self,
        entity_id: UUID,
        nse_symbol: str,
        start_date: date,
        end_date: date,
    ) -> tuple[list[IngestedFiling], IngestionResult]:
        target = EntityTarget(
            entity_id=entity_id,
            market="IN",
            exchange="XNSE",
            ticker=nse_symbol,
            currency="INR",
        )
        res = self.nse_adapter.fetch_filings(target, start_date, end_date)
        return (
            res.filings,
            IngestionResult(
                provider="nse_india",
                status=res.status,
                filings_ingested=len(res.filings),
                issues=res.issues,
            ),
        )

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

    def _resolve_yahoo_candidates(self, target: EntityTarget) -> list[str]:
        if target.yahoo_symbol:
            return [target.yahoo_symbol]
        if target.ticker.startswith("^"):
            return [target.ticker]
        if target.exchange == "XBOM":
            return [f"{target.ticker}.BO", f"{target.ticker}.NS"]
        return [f"{target.ticker}.NS", f"{target.ticker}.BO"]

    def _fetch_prices_for_target(
        self,
        target: EntityTarget,
        start_date: date,
        end_date: date,
    ) -> ProviderFetchResult:
        candidates = self._resolve_yahoo_candidates(target)
        last_result: ProviderFetchResult | None = None
        for idx, sym in enumerate(candidates):
            exch = "XBOM" if sym.endswith(".BO") else target.exchange
            if isinstance(self.price_provider, YahooFinancePriceProvider):
                res = self.price_provider.fetch_daily_history_result(
                    entity_id=target.entity_id,
                    symbol=sym,
                    exchange=exch,
                    currency="INR",
                    start_date=start_date,
                    end_date=end_date,
                )
            else:
                bars, actions, issues = self.price_provider.fetch_daily_history(
                    entity_id=target.entity_id,
                    symbol=sym,
                    exchange=exch,
                    currency="INR",
                    start_date=start_date,
                    end_date=end_date,
                )
                status: WorkerStatus = "OK" if bars and not issues else ("PARTIAL" if bars else "FAILED")
                struct_issues: list[IngestionIssue] = []
                if not bars:
                    struct_issues.append(
                        IngestionIssue(
                            entity_id=target.entity_id,
                            ticker=sym,
                            exchange=exch,
                            source_provider="yfinance",
                            failure_reason="HISTORICAL_COVERAGE_UNAVAILABLE",
                            status="FAILED",
                            message=issues[0] if issues else f"No OHLCV bars for {sym}.",
                        )
                    )
                res = ProviderFetchResult(
                    provider="yfinance",
                    status=status,
                    ohlcv_bars=bars,
                    corporate_actions=actions,
                    structured_issues=struct_issues,
                    issues=issues,
                )
            last_result = res
            if res.ohlcv_bars:
                return res
            if idx == 0 and len(candidates) > 1:
                continue
        assert last_result is not None
        return last_result

    def ingest_entity(
        self,
        target: EntityTarget,
        start_date: date,
        end_date: date,
        target_forms: set[str] | None = None,
        include_prices: bool = True,
        include_nse: bool = True,
        include_bse: bool = True,
        include_dalalos: bool = False,
    ) -> ProviderFetchResult:
        filings: list[IngestedFiling] = []
        bars: list[IngestedOhlcvBar] = []
        actions: list[IngestedCorporateAction] = []
        structured_issues: list[IngestionIssue] = []
        issues: list[str] = []
        retries_attempted = 0
        provider_statuses: dict[str, WorkerStatus] = {}

        if include_prices:
            price_res = self._fetch_prices_for_target(target, start_date, end_date)
            bars.extend(price_res.ohlcv_bars)
            actions.extend(price_res.corporate_actions)
            structured_issues.extend(price_res.structured_issues)
            issues.extend(price_res.issues)
            retries_attempted += price_res.retries_attempted
            provider_statuses["yfinance"] = price_res.status

        if target.entity_type == "EQUITY":
            if include_nse:
                nse_res = self.nse_adapter.fetch_filings(target, start_date, end_date, target_forms=target_forms)
                filings.extend(nse_res.filings)
                structured_issues.extend(nse_res.structured_issues)
                issues.extend(nse_res.issues)
                retries_attempted += nse_res.retries_attempted
                provider_statuses["nse_india"] = nse_res.status

            if include_bse:
                bse_res = self.bse_adapter.fetch_filings(target, start_date, end_date, target_forms=target_forms)
                filings.extend(bse_res.filings)
                structured_issues.extend(bse_res.structured_issues)
                issues.extend(bse_res.issues)
                retries_attempted += bse_res.retries_attempted
                provider_statuses["bse_india"] = bse_res.status

            if include_dalalos:
                dal_res = self.dalalos_adapter.fetch_filings(target, start_date, end_date, target_forms=target_forms)
                filings.extend(dal_res.filings)
                structured_issues.extend(dal_res.structured_issues)
                issues.extend(dal_res.issues)
                retries_attempted += dal_res.retries_attempted
                provider_statuses["dalalos"] = dal_res.status

        statuses = list(provider_statuses.values())
        if not statuses:
            agg_status: WorkerStatus = "OK"
        elif all(s == "OK" for s in statuses):
            agg_status = "OK"
        elif all(s == "BLOCKED" for s in statuses):
            agg_status = "BLOCKED"
        elif any(s in ("OK", "PARTIAL") for s in statuses):
            agg_status = "PARTIAL"
        else:
            agg_status = "FAILED"

        return ProviderFetchResult(
            provider=self.worker_name,
            status=agg_status,
            filings=filings,
            ohlcv_bars=bars,
            corporate_actions=actions,
            structured_issues=structured_issues,
            issues=issues,
            retries_attempted=retries_attempted,
            metadata={"ticker": target.ticker, "provider_statuses": provider_statuses},
        )

    def ingest_sandbox_india_batch(
        self,
        targets: Sequence[EntityTarget],
        start_date: date,
        end_date: date,
        include_prices: bool = True,
        include_nse: bool = True,
        include_bse: bool = True,
        include_dalalos: bool = False,
    ) -> tuple[list[ProviderFetchResult], IngestionMetrics]:
        started_at = datetime.now(UTC)
        results: list[ProviderFetchResult] = []
        breakdown: dict[FailureReason, int] = {}
        provider_statuses: dict[str, WorkerStatus] = {}
        succeeded = partial = blocked = failed = 0
        filings_total = bars_total = actions_total = missing_total = retries_total = 0

        for target in targets:
            res = self.ingest_entity(
                target=target,
                start_date=start_date,
                end_date=end_date,
                include_prices=include_prices,
                include_nse=include_nse,
                include_bse=include_bse,
                include_dalalos=include_dalalos,
            )
            results.append(res)
            if res.status == "OK":
                succeeded += 1
            elif res.status == "PARTIAL":
                partial += 1
            elif res.status == "BLOCKED":
                blocked += 1
            else:
                failed += 1

            filings_total += len(res.filings)
            bars_total += len(res.ohlcv_bars)
            actions_total += len(res.corporate_actions)
            missing_total += sum(1 for b in res.ohlcv_bars if b.is_missing)
            retries_total += res.retries_attempted

            for issue in res.structured_issues:
                breakdown[issue.failure_reason] = breakdown.get(issue.failure_reason, 0) + 1
            for prov, st in res.metadata.get("provider_statuses", {}).items():
                provider_statuses[prov] = st

        finished_at = datetime.now(UTC)
        metrics = IngestionMetrics(
            run_id=uuid4(),
            worker_name=self.worker_name,
            market="IN",
            started_at_utc=started_at,
            finished_at_utc=finished_at,
            duration_seconds=max(0.0, (finished_at - started_at).total_seconds()),
            entities_total=len(targets),
            entities_succeeded=succeeded,
            entities_partial=partial,
            entities_blocked=blocked,
            entities_failed=failed,
            filings_fetched=filings_total,
            ohlcv_bars_fetched=bars_total,
            corporate_actions_fetched=actions_total,
            missing_bars_flagged=missing_total,
            retries_attempted=retries_total,
            failure_breakdown=breakdown,
            provider_statuses=provider_statuses,
        )
        return results, metrics
