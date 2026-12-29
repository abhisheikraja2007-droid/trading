from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any, Protocol
from uuid import UUID

import pandas as pd
import yfinance as yf

from pit_research.calendars import ExchangeCalendarService
from pit_research.db.temporal import ALLOWED_EXCHANGE_TIMEZONES
from pit_research.ingestion.base import (
    IngestedCorporateAction,
    IngestedOhlcvBar,
    RawPayloadStore,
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


class YahooFinancePriceProvider:
    def __init__(self, payload_store: RawPayloadStore, processing_version: str = "0.1.0") -> None:
        self.payload_store = payload_store
        self.processing_version = processing_version
        self.calendar_service = ExchangeCalendarService()

    def fetch_daily_history(
        self,
        entity_id: UUID,
        symbol: str,
        exchange: str,
        currency: str,
        start_date: date,
        end_date: date,
    ) -> tuple[list[IngestedOhlcvBar], list[IngestedCorporateAction], list[str]]:
        issues: list[str] = []
        retrieved_at = datetime.now(UTC)
        ticker = yf.Ticker(symbol)
        hist = ticker.history(
            start=start_date.isoformat(),
            end=(pd.Timestamp(end_date) + pd.Timedelta(days=1)).date().isoformat(),
            interval="1d",
            auto_adjust=False,
            actions=True,
        )
        if hist is None or hist.empty:
            issues.append(f"No OHLCV data returned by yfinance for {symbol} ({exchange}) [{start_date}, {end_date}].")
            return [], [], issues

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
                session_rec.session_close_utc
                if session_rec is not None and session_rec.session_close_utc is not None
                else datetime(bar_date.year, bar_date.month, bar_date.day, 16, 0, tzinfo=UTC)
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

        for trading_date, s_rec in session_by_date.items():
            if (
                trading_date not in seen_dates
                and s_rec.session_close_utc is not None
                and s_rec.session_close_utc <= retrieved_at
            ):
                issues.append(f"Missing OHLCV bar on {symbol} ({exchange}) for trading session {trading_date}.")
                bars.append(
                    IngestedOhlcvBar(
                        entity_id=entity_id,
                        exchange=exchange,
                        trade_date=trading_date,
                        timestamp=s_rec.session_close_utc,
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

        return bars, actions, issues
