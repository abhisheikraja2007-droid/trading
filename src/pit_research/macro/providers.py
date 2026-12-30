import calendar
import csv
import io
import os
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any

import httpx
import pandas as pd
import yfinance as yf

from pit_research.db.temporal import ensure_utc, normalize_to_utc
from pit_research.ingestion.base import RawPayloadStore
from pit_research.ingestion.retry import (
    ConfigurableRateLimiter,
    RetryableHttpError,
    RetryConfig,
    execute_with_retry,
    request_with_retry,
)
from pit_research.phase2.contracts import (
    MacroFactorDefinition,
    MacroObservationCandidate,
)

DEFAULT_MACRO_PROCESSING_VERSION = "phase2_macro_v1.0.0"
FRED_CSV_BASE_URL = "https://fred.stlouisfed.org/graph/fredgraph.csv"
FRED_API_OBSERVATIONS_URL = "https://api.stlouisfed.org/fred/series/observations"


def get_default_macro_factors() -> list[MacroFactorDefinition]:
    return [
        MacroFactorDefinition(
            factor_id="US_10Y_YIELD",
            name="US 10-Year Treasury Yield",
            market="US",
            frequency="DAILY",
            units="PERCENT",
            source_provider="yfinance",
            source_ticker="^TNX",
            publication_lag_days=0,
        ),
        MacroFactorDefinition(
            factor_id="US_3M_TBILL",
            name="US 3-Month Treasury Bill Yield",
            market="US",
            frequency="DAILY",
            units="PERCENT",
            source_provider="yfinance",
            source_ticker="^IRX",
            publication_lag_days=0,
        ),
        MacroFactorDefinition(
            factor_id="US_VIX",
            name="CBOE Volatility Index (VIX)",
            market="US",
            frequency="DAILY",
            units="INDEX",
            source_provider="yfinance",
            source_ticker="^VIX",
            publication_lag_days=0,
        ),
        MacroFactorDefinition(
            factor_id="SP500_INDEX",
            name="S&P 500 Index",
            market="US",
            frequency="DAILY",
            units="INDEX",
            source_provider="yfinance",
            source_ticker="^GSPC",
            publication_lag_days=0,
        ),
        MacroFactorDefinition(
            factor_id="USD_INR",
            name="USD/INR Exchange Rate",
            market="GLOBAL",
            frequency="DAILY",
            units="FX_RATE",
            source_provider="yfinance",
            source_ticker="USDINR=X",
            publication_lag_days=0,
        ),
        MacroFactorDefinition(
            factor_id="DXY_INDEX",
            name="US Dollar Index (DXY)",
            market="GLOBAL",
            frequency="DAILY",
            units="INDEX",
            source_provider="yfinance",
            source_ticker="DX-Y.NYB",
            publication_lag_days=0,
        ),
        MacroFactorDefinition(
            factor_id="BRENT_CRUDE",
            name="Brent Crude Oil Futures",
            market="GLOBAL",
            frequency="DAILY",
            units="USD_BBL",
            source_provider="yfinance",
            source_ticker="BZ=F",
            publication_lag_days=0,
        ),
        MacroFactorDefinition(
            factor_id="NIFTY50_INDEX",
            name="NIFTY 50 Index",
            market="IN",
            frequency="DAILY",
            units="INDEX",
            source_provider="yfinance",
            source_ticker="^NSEI",
            publication_lag_days=0,
        ),
        MacroFactorDefinition(
            factor_id="INDIA_VIX",
            name="India VIX",
            market="IN",
            frequency="DAILY",
            units="INDEX",
            source_provider="yfinance",
            source_ticker="^INDIAVIX",
            publication_lag_days=0,
        ),
        MacroFactorDefinition(
            factor_id="US_HY_SPREAD",
            name="ICE BofA US High Yield Index Option-Adjusted Spread",
            market="US",
            frequency="DAILY",
            units="PERCENT",
            source_provider="fred_public_csv",
            source_ticker="BAMLH0A0HYM2",
            publication_lag_days=1,
        ),
        MacroFactorDefinition(
            factor_id="US_CPI_INDEX",
            name="US Consumer Price Index for All Urban Consumers",
            market="US",
            frequency="MONTHLY",
            units="INDEX",
            source_provider="fred_public_csv",
            source_ticker="CPIAUCSL",
            publication_lag_days=14,
        ),
    ]


def _to_decimal(val: Any) -> Decimal | None:
    if val is None or pd.isna(val):
        return None
    try:
        num = float(val)
    except (TypeError, ValueError):
        return None
    if pd.isna(num):
        return None
    return Decimal(str(round(num, 8)))


def _compute_period_return(prev_val: Decimal | None, curr_val: Decimal | None, units: str) -> float | None:
    if prev_val is None or curr_val is None:
        return None
    curr_f = float(curr_val)
    prev_f = float(prev_val)
    if units == "PERCENT":
        return (curr_f - prev_f) / 100.0
    if prev_f <= 0.0:
        return None
    return (curr_f - prev_f) / prev_f


def _resolve_publication_schedule(factor: MacroFactorDefinition) -> tuple[str, int, int]:
    if factor.market == "IN":
        return "Asia/Kolkata", 15, 30
    if factor.source_provider == "fred_public_csv":
        if factor.frequency == "MONTHLY":
            return "America/New_York", 8, 30
        return "America/New_York", 17, 0
    if factor.market == "US":
        return "America/New_York", 16, 0
    return "America/New_York", 17, 0


def compute_macro_publication_timestamps(
    observation_date: date,
    factor: MacroFactorDefinition,
    realtime_start_date: date | None = None,
) -> tuple[datetime, str, datetime]:
    tz_name, close_hour, close_minute = _resolve_publication_schedule(factor)
    if factor.frequency == "MONTHLY":
        last_dom = calendar.monthrange(observation_date.year, observation_date.month)[1]
        anchor_date = date(observation_date.year, observation_date.month, last_dom)
    else:
        anchor_date = observation_date

    lagged_date = anchor_date + timedelta(days=max(0, factor.publication_lag_days))
    if realtime_start_date is not None and realtime_start_date > lagged_date:
        pub_date = realtime_start_date
    else:
        pub_date = lagged_date

    pub_utc = normalize_to_utc(
        datetime(pub_date.year, pub_date.month, pub_date.day, close_hour, close_minute),
        tz_name,
    )
    obs_start_utc = datetime(observation_date.year, observation_date.month, observation_date.day, tzinfo=UTC)
    if pub_utc <= obs_start_utc:
        next_day = observation_date + timedelta(days=1)
        pub_utc = normalize_to_utc(
            datetime(next_day.year, next_day.month, next_day.day, close_hour, close_minute),
            tz_name,
        )
    return pub_utc, tz_name, ensure_utc(pub_utc)


class YahooMacroAdapter:
    provider_name: str = "yfinance"

    def __init__(
        self,
        payload_store: RawPayloadStore,
        processing_version: str = DEFAULT_MACRO_PROCESSING_VERSION,
        retry_config: RetryConfig | None = None,
        rate_limiter: ConfigurableRateLimiter | None = None,
    ) -> None:
        self.payload_store = payload_store
        self.processing_version = processing_version
        self.retry_config = retry_config or RetryConfig(max_attempts=3, base_delay_seconds=0.5, max_delay_seconds=10.0)
        self.rate_limiter = rate_limiter or ConfigurableRateLimiter(requests_per_second=5.0, burst_capacity=2)

    def _download_history(self, ticker_symbol: str, start_date: date, end_date: date) -> pd.DataFrame:
        end_exclusive = (end_date + timedelta(days=1)).isoformat()

        def _call() -> pd.DataFrame:
            ticker = yf.Ticker(ticker_symbol)
            return ticker.history(
                start=start_date.isoformat(),
                end=end_exclusive,
                interval="1d",
                auto_adjust=False,
                actions=False,
            )

        hist, _ = execute_with_retry(_call, config=self.retry_config, rate_limiter=self.rate_limiter)
        return hist

    def fetch_series(
        self,
        factor: MacroFactorDefinition,
        start_date: date,
        end_date: date,
    ) -> tuple[list[MacroObservationCandidate], list[str]]:
        retrieved_at = datetime.now(UTC)
        try:
            hist = self._download_history(factor.source_ticker, start_date, end_date)
        except Exception as exc:
            return [], [f"yfinance macro fetch failed for {factor.factor_id} ({factor.source_ticker}): {exc}"]

        if hist is None or hist.empty:
            return [], [
                f"No macro data returned by yfinance for {factor.factor_id} ({factor.source_ticker}) "
                f"[{start_date}, {end_date}]."
            ]

        raw_records = hist.reset_index().to_dict(orient="records")
        raw_ref, payload_sha256 = self.payload_store.save_json("yfinance", f"macro_{factor.factor_id}", raw_records)

        by_date: dict[date, Decimal | None] = {}
        for idx_ts, row in hist.iterrows():
            obs_date = pd.Timestamp(idx_ts).date()
            if obs_date < start_date or obs_date > end_date:
                continue
            adj_val = row.get("Adj Close") if "Adj Close" in row.index else None
            close_val = row.get("Close") if "Close" in row.index else None
            val = _to_decimal(adj_val)
            if val is None:
                val = _to_decimal(close_val)
            by_date[obs_date] = val

        observations: list[MacroObservationCandidate] = []
        prev_valid: Decimal | None = None
        for obs_date in sorted(by_date):
            val = by_date[obs_date]
            is_missing = val is None
            ret_1d = None if is_missing else _compute_period_return(prev_valid, val, factor.units)
            if val is not None:
                prev_valid = val
            source_pub_at, source_tz, pub_utc = compute_macro_publication_timestamps(obs_date, factor)
            observations.append(
                MacroObservationCandidate(
                    factor_id=factor.factor_id,
                    observation_date=obs_date,
                    value=val,
                    return_1d=ret_1d,
                    source_published_at=source_pub_at,
                    source_timezone=source_tz,
                    published_at_utc=pub_utc,
                    retrieved_at_utc=retrieved_at,
                    raw_payload_reference=raw_ref,
                    payload_sha256=payload_sha256,
                    is_missing=is_missing,
                    processing_version=self.processing_version,
                )
            )
        return observations, []


class FredPublicCsvAdapter:
    provider_name: str = "fred_public_csv"

    def __init__(
        self,
        payload_store: RawPayloadStore,
        processing_version: str = DEFAULT_MACRO_PROCESSING_VERSION,
        retry_config: RetryConfig | None = None,
        rate_limiter: ConfigurableRateLimiter | None = None,
        fred_api_key: str | None = None,
        http_client: httpx.Client | None = None,
        timeout_seconds: float = 30.0,
    ) -> None:
        self.payload_store = payload_store
        self.processing_version = processing_version
        self.retry_config = retry_config or RetryConfig(max_attempts=3, base_delay_seconds=0.5, max_delay_seconds=10.0)
        self.rate_limiter = rate_limiter or ConfigurableRateLimiter(requests_per_second=3.0, burst_capacity=2)
        self.fred_api_key = fred_api_key if fred_api_key is not None else os.environ.get("FRED_API_KEY")
        self._http_client = http_client
        self.timeout_seconds = timeout_seconds

    def _fetch_realtime_dates(
        self,
        client: httpx.Client,
        factor: MacroFactorDefinition,
        start_date: date,
        end_date: date,
    ) -> tuple[dict[date, date], str | None]:
        if not self.fred_api_key:
            return {}, None
        try:
            resp, _ = request_with_retry(
                client,
                "GET",
                FRED_API_OBSERVATIONS_URL,
                params={
                    "series_id": factor.source_ticker,
                    "api_key": self.fred_api_key,
                    "file_type": "json",
                    "observation_start": start_date.isoformat(),
                    "observation_end": end_date.isoformat(),
                },
                retry_config=self.retry_config,
                rate_limiter=self.rate_limiter,
            )
            resp.raise_for_status()
            payload = resp.json()
            realtime_map: dict[date, date] = {}
            for item in payload.get("observations", []):
                raw_obs_date = item.get("date")
                raw_rt = item.get("realtime_start")
                if isinstance(raw_obs_date, str) and isinstance(raw_rt, str):
                    realtime_map[date.fromisoformat(raw_obs_date)] = date.fromisoformat(raw_rt)
            return realtime_map, None
        except Exception as exc:
            return {}, f"Optional FRED_API_KEY enrichment skipped for {factor.factor_id}: {exc}"

    def _parse_fred_csv(
        self,
        csv_text: str,
        start_date: date,
        end_date: date,
    ) -> dict[date, Decimal | None]:
        reader = csv.reader(io.StringIO(csv_text))
        rows = list(reader)
        if not rows:
            raise ValueError("Empty FRED CSV response")
        header = [col.strip().lower() for col in rows[0]]
        if len(header) < 2 or header[0] not in {"date", "observation_date"}:
            raise ValueError(f"Unexpected FRED CSV header: {rows[0]!r}")

        parsed: dict[date, Decimal | None] = {}
        for row in rows[1:]:
            if len(row) < 2:
                continue
            date_str = row[0].strip()
            val_str = row[1].strip()
            if not date_str:
                continue
            obs_date = date.fromisoformat(date_str)
            if obs_date < start_date or obs_date > end_date:
                continue
            if not val_str or val_str == "." or val_str.lower() in {"nan", "null", "na"}:
                parsed[obs_date] = None
                continue
            try:
                parsed[obs_date] = Decimal(val_str).quantize(Decimal("0.00000001"))
            except InvalidOperation:
                parsed[obs_date] = None
        return parsed

    def fetch_series(
        self,
        factor: MacroFactorDefinition,
        start_date: date,
        end_date: date,
    ) -> tuple[list[MacroObservationCandidate], list[str]]:
        retrieved_at = datetime.now(UTC)
        url = f"{FRED_CSV_BASE_URL}?id={factor.source_ticker}"
        issues: list[str] = []

        own_client = self._http_client is None
        client = self._http_client or httpx.Client(timeout=self.timeout_seconds, follow_redirects=True)
        try:
            resp, _ = request_with_retry(
                client,
                "GET",
                url,
                retry_config=self.retry_config,
                rate_limiter=self.rate_limiter,
            )
            resp.raise_for_status()
            csv_bytes = resp.content
            realtime_dates, api_issue = self._fetch_realtime_dates(client, factor, start_date, end_date)
            if api_issue is not None:
                issues.append(api_issue)
        except (httpx.HTTPError, RetryableHttpError) as exc:
            return [], [f"FRED CSV fetch failed for {factor.factor_id} ({factor.source_ticker}): {exc}"]
        finally:
            if own_client:
                client.close()

        try:
            csv_text = csv_bytes.decode("utf-8")
            parsed_by_date = self._parse_fred_csv(csv_text, start_date, end_date)
        except Exception as exc:
            return [], [f"FRED CSV parse failed for {factor.factor_id} ({factor.source_ticker}): {exc}"]

        if not parsed_by_date:
            issues.append(
                f"No FRED observations found for {factor.factor_id} ({factor.source_ticker}) "
                f"in [{start_date}, {end_date}]."
            )
            return [], issues

        raw_ref, payload_sha256 = self.payload_store.save_bytes(
            "fred_public_csv",
            f"macro_{factor.factor_id}",
            csv_bytes,
            ext="csv",
        )

        observations: list[MacroObservationCandidate] = []
        prev_valid: Decimal | None = None
        for obs_date in sorted(parsed_by_date):
            val = parsed_by_date[obs_date]
            is_missing = val is None
            ret_1d = None if is_missing else _compute_period_return(prev_valid, val, factor.units)
            if val is not None:
                prev_valid = val
            source_pub_at, source_tz, pub_utc = compute_macro_publication_timestamps(
                obs_date,
                factor,
                realtime_start_date=realtime_dates.get(obs_date),
            )
            observations.append(
                MacroObservationCandidate(
                    factor_id=factor.factor_id,
                    observation_date=obs_date,
                    value=val,
                    return_1d=ret_1d,
                    source_published_at=source_pub_at,
                    source_timezone=source_tz,
                    published_at_utc=pub_utc,
                    retrieved_at_utc=retrieved_at,
                    raw_payload_reference=raw_ref,
                    payload_sha256=payload_sha256,
                    is_missing=is_missing,
                    processing_version=self.processing_version,
                )
            )
        return observations, issues
