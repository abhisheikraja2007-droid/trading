from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any, Protocol
from uuid import UUID

import pandas as pd
import yfinance as yf

from pit_research.calendars import ExchangeCalendarService
from pit_research.db.temporal import ALLOWED_EXCHANGE_TIMEZONES, ensure_utc, normalize_to_utc
from pit_research.ingestion.base import (
    IngestedCorporateAction,
    IngestedOhlcvBar,
    RawPayloadStore,
)
from pit_research.ingestion.contracts import (
    FailureReason,
    IngestionIssue,
    ProviderFetchResult,
    WorkerStatus,
)
from pit_research.ingestion.retry import (
    ConfigurableRateLimiter,
    RetryConfig,
    execute_with_retry,
)


class PriceProvider(Protocol):
    def fetch_daily_history(
        self,
        entity_id: UUID,
        symbol: str,
        exchange: str,
        currency: str,
        start_date: date,
        end_date: date,
    ) -> tuple[list[IngestedOhlcvBar], list[IngestedCorporateAction], list[str]]: ...


def _to_decimal(val: Any) -> Decimal | None:
    if val is None or pd.isna(val):
        return None
    return Decimal(str(round(float(val), 6)))


def _default_session_close_utc(bar_date: date, exchange: str, tz_name: str) -> datetime:
    close_hour, close_minute = (15, 30) if exchange in ("XNSE", "XBOM") else (16, 0)
    return normalize_to_utc(datetime(bar_date.year, bar_date.month, bar_date.day, close_hour, close_minute), tz_name)


class YahooFinancePriceProvider:
    provider_name: str = "yfinance"

    def __init__(
        self,
        payload_store: RawPayloadStore,
        processing_version: str = "0.1.0",
        retry_config: RetryConfig | None = None,
        rate_limiter: ConfigurableRateLimiter | None = None,
    ) -> None:
        self.payload_store = payload_store
        self.processing_version = processing_version
        self.calendar_service = ExchangeCalendarService()
        self.retry_config = retry_config or RetryConfig(max_attempts=3, base_delay_seconds=0.5, max_delay_seconds=10.0)
        self.rate_limiter = rate_limiter or ConfigurableRateLimiter(requests_per_second=5.0, burst_capacity=2)

    def _download_history(self, symbol: str, start_date: date, end_date: date) -> tuple[pd.DataFrame, int]:
        end_exclusive = (pd.Timestamp(end_date) + pd.Timedelta(days=1)).date().isoformat()

        def _call() -> pd.DataFrame:
            ticker = yf.Ticker(symbol)
            return ticker.history(
                start=start_date.isoformat(),
                end=end_exclusive,
                interval="1d",
                auto_adjust=False,
                actions=True,
            )

        hist, outcome = execute_with_retry(_call, config=self.retry_config, rate_limiter=self.rate_limiter)
        return hist, outcome.retries_attempted

    def fetch_daily_history(
        self,
        entity_id: UUID,
        symbol: str,
        exchange: str,
        currency: str,
        start_date: date,
        end_date: date,
    ) -> tuple[list[IngestedOhlcvBar], list[IngestedCorporateAction], list[str]]:
        res = self.fetch_daily_history_result(
            entity_id=entity_id,
            symbol=symbol,
            exchange=exchange,
            currency=currency,
            start_date=start_date,
            end_date=end_date,
        )
        return res.ohlcv_bars, res.corporate_actions, res.issues

    def fetch_daily_history_result(
        self,
        entity_id: UUID,
        symbol: str,
        exchange: str,
        currency: str,
        start_date: date,
        end_date: date,
    ) -> ProviderFetchResult:
        issues: list[str] = []
        structured_issues: list[IngestionIssue] = []
        retrieved_at = datetime.now(UTC)

        try:
            hist, retries_attempted = self._download_history(symbol, start_date, end_date)
        except Exception as exc:
            msg = f"yfinance fetch failed for {symbol} ({exchange}) [{start_date}, {end_date}]: {exc}"
            structured_issues.append(
                IngestionIssue(
                    entity_id=entity_id,
                    ticker=symbol,
                    exchange=exchange,
                    source_provider=self.provider_name,
                    failure_reason="SOURCE_INACCESSIBLE",
                    status="FAILED",
                    message=msg,
                )
            )
            return ProviderFetchResult(
                provider=self.provider_name,
                status="FAILED",
                structured_issues=structured_issues,
                issues=[msg],
            )

        if hist is None or hist.empty:
            msg = (
                f"No OHLCV data returned by yfinance for {symbol} ({exchange}) [{start_date}, {end_date}]; "
                "symbol may be delisted or historical coverage unavailable."
            )
            structured_issues.append(
                IngestionIssue(
                    entity_id=entity_id,
                    ticker=symbol,
                    exchange=exchange,
                    source_provider=self.provider_name,
                    failure_reason="HISTORICAL_COVERAGE_UNAVAILABLE",
                    status="FAILED",
                    message=msg,
                )
            )
            return ProviderFetchResult(
                provider=self.provider_name,
                status="FAILED",
                structured_issues=structured_issues,
                issues=[msg],
                retries_attempted=retries_attempted,
            )

        raw_records = hist.reset_index().to_dict(orient="records")
        raw_ref, _ = self.payload_store.save_json("yfinance", f"ohlcv_{symbol}", raw_records)

        sessions = self.calendar_service.build_sessions(exchange, start_date, end_date)
        session_by_date = {s.session_date: s for s in sessions if s.is_trading_day}
        tz_name = ALLOWED_EXCHANGE_TIMEZONES[exchange]

        bars: list[IngestedOhlcvBar] = []
        actions: list[IngestedCorporateAction] = []
        seen_dates: set[date] = set()

        for idx_ts, row in hist.iterrows():
            bar_date = pd.Timestamp(idx_ts).date()
            if bar_date < start_date or bar_date > end_date:
                continue
            seen_dates.add(bar_date)
            session_rec = session_by_date.get(bar_date)
            trade_ts_utc = (
                ensure_utc(session_rec.session_close_utc)
                if session_rec is not None and session_rec.session_close_utc is not None
                else _default_session_close_utc(bar_date, exchange, tz_name)
            )
            open_p = _to_decimal(row.get("Open"))
            high_p = _to_decimal(row.get("High"))
            low_p = _to_decimal(row.get("Low"))
            close_p = _to_decimal(row.get("Close"))
            adj_close_p = _to_decimal(row.get("Adj Close"))
            vol_raw = row.get("Volume")
            volume = int(vol_raw) if vol_raw is not None and not pd.isna(vol_raw) else None
            rec_id = f"{symbol}:{bar_date.isoformat()}"

            bars.append(
                IngestedOhlcvBar(
                    entity_id=entity_id,
                    exchange=exchange,
                    trade_date=bar_date,
                    timestamp=trade_ts_utc,
                    open=open_p,
                    high=high_p,
                    low=low_p,
                    close=close_p,
                    adjusted_close=adj_close_p,
                    volume=volume,
                    currency=currency,
                    adjustment_method="RAW_UNADJUSTED",
                    is_missing=close_p is None,
                    source_provider="yfinance",
                    source_record_id=rec_id,
                    retrieved_at=retrieved_at,
                    raw_payload_ref=raw_ref,
                    processing_version=self.processing_version,
                    data_quality_status="VERIFIED" if close_p is not None else "MISSING_PRICE",
                )
            )
            if adj_close_p is not None and close_p is not None and close_p > 0:
                factor = adj_close_p / close_p
                bars.append(
                    IngestedOhlcvBar(
                        entity_id=entity_id,
                        exchange=exchange,
                        trade_date=bar_date,
                        timestamp=trade_ts_utc,
                        open=(open_p * factor).quantize(Decimal("0.000001")) if open_p is not None else None,
                        high=(high_p * factor).quantize(Decimal("0.000001")) if high_p is not None else None,
                        low=(low_p * factor).quantize(Decimal("0.000001")) if low_p is not None else None,
                        close=adj_close_p,
                        adjusted_close=adj_close_p,
                        volume=volume,
                        currency=currency,
                        adjustment_method="SPLIT_AND_DIVIDEND_TOTAL_RETURN",
                        is_missing=False,
                        source_provider="yfinance",
                        source_record_id=f"{rec_id}:adj",
                        retrieved_at=retrieved_at,
                        raw_payload_ref=raw_ref,
                        processing_version=self.processing_version,
                        data_quality_status="VERIFIED",
                    )
                )

            div_val = row.get("Dividends")
            if div_val is not None and not pd.isna(div_val) and float(div_val) > 0.0:
                actions.append(
                    IngestedCorporateAction(
                        entity_id=entity_id,
                        action_type="CASH_DIVIDEND",
                        ex_date=bar_date,
                        announced_at=None,
                        effective_at=trade_ts_utc,
                        cash_amount=_to_decimal(div_val),
                        currency=currency,
                        adjustment_methodology="CASH_DIVIDEND_EX_DATE",
                        source_provider="yfinance",
                        source_record_id=f"{symbol}:div:{bar_date.isoformat()}",
                        source_published_at=trade_ts_utc,
                        source_timezone=tz_name,
                        retrieved_at_utc=retrieved_at,
                        raw_payload_ref=raw_ref,
                        processing_version=self.processing_version,
                    )
                )

            split_val = row.get("Stock Splits")
            if split_val is not None and not pd.isna(split_val) and float(split_val) != 0.0:
                ratio = float(split_val)
                action_type = "SPLIT" if ratio >= 1.0 else "REVERSE_SPLIT"
                actions.append(
                    IngestedCorporateAction(
                        entity_id=entity_id,
                        action_type=action_type,
                        ex_date=bar_date,
                        announced_at=None,
                        effective_at=trade_ts_utc,
                        split_ratio=Decimal(str(ratio)),
                        ratio_numerator=Decimal(str(ratio)),
                        ratio_denominator=Decimal("1"),
                        adjustment_methodology="STOCK_SPLIT_RATIO",
                        source_provider="yfinance",
                        source_record_id=f"{symbol}:split:{bar_date.isoformat()}",
                        source_published_at=trade_ts_utc,
                        source_timezone=tz_name,
                        retrieved_at_utc=retrieved_at,
                        raw_payload_ref=raw_ref,
                        processing_version=self.processing_version,
                    )
                )

        missing_dates: list[date] = []
        for trading_date, s_rec in session_by_date.items():
            if (
                trading_date not in seen_dates
                and s_rec.session_close_utc is not None
                and ensure_utc(s_rec.session_close_utc) <= retrieved_at
            ):
                missing_dates.append(trading_date)
                issues.append(f"Missing OHLCV bar on {symbol} ({exchange}) for trading session {trading_date}.")
                bars.append(
                    IngestedOhlcvBar(
                        entity_id=entity_id,
                        exchange=exchange,
                        trade_date=trading_date,
                        timestamp=ensure_utc(s_rec.session_close_utc),
                        currency=currency,
                        adjustment_method="RAW_UNADJUSTED",
                        is_missing=True,
                        source_provider="yfinance",
                        source_record_id=f"{symbol}:{trading_date.isoformat()}:missing",
                        retrieved_at=retrieved_at,
                        raw_payload_ref=raw_ref,
                        processing_version=self.processing_version,
                        data_quality_status="MISSING_BAR",
                    )
                )

        if missing_dates:
            reason: FailureReason = "NO_SOURCE_RECORD"
            structured_issues.append(
                IngestionIssue(
                    entity_id=entity_id,
                    ticker=symbol,
                    exchange=exchange,
                    source_provider=self.provider_name,
                    failure_reason=reason,
                    status="PARTIAL" if seen_dates else "FAILED",
                    message=(
                        f"{len(missing_dates)} trading session(s) missing OHLCV bars for {symbol} ({exchange}) "
                        f"in [{start_date}, {end_date}]."
                    ),
                    details={"missing_dates_count": len(missing_dates), "first_missing": missing_dates[0].isoformat()},
                )
            )

        status: WorkerStatus = "OK" if seen_dates and not issues else ("PARTIAL" if seen_dates else "FAILED")
        return ProviderFetchResult(
            provider=self.provider_name,
            status=status,
            ohlcv_bars=bars,
            corporate_actions=actions,
            structured_issues=structured_issues,
            issues=issues,
            retries_attempted=retries_attempted,
            metadata={"symbol": symbol, "exchange": exchange, "trading_days_found": len(seen_dates)},
        )
