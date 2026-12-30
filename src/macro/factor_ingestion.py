import csv
import hashlib
import io
import json
from collections.abc import Sequence
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any
from uuid import uuid4
from zoneinfo import ZoneInfo

import httpx
import yfinance as yf
from pydantic import BaseModel, ConfigDict
from sqlalchemy import and_, select
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.orm import Session

from macro.factor_registry import MacroFactorSpec, get_factor_spec, sync_macro_factor_registry
from pit_research.config import get_settings
from pit_research.db.models import MacroFactorObservation
from pit_research.db.temporal import ALLOWED_EXCHANGE_TIMEZONES, ensure_utc
from pit_research.ingestion.base import RawPayloadStore
from pit_research.ingestion.retry import RetryConfig, execute_with_retry, request_with_retry

STEP2_MACRO_PROCESSING_VERSION = "step2_macro_v1.0.0"
FREDGRAPH_CSV_URL = "https://fred.stlouisfed.org/graph/fredgraph.csv"
ALFREDGRAPH_CSV_URL = "https://alfred.stlouisfed.org/graph/alfredgraph.csv"
US_TREASURY_CSV_URL_TEMPLATE = (
    "https://home.treasury.gov/resource-center/data-chart-center/interest-rates/"
    "daily-treasury-rates.csv/{year}/all"
)


class VintageObservationCandidate(BaseModel):
    model_config = ConfigDict(frozen=True)

    factor_code: str
    observation_date: date
    observation_value: Decimal | None = None
    return_1d: float | None = None
    market_close_utc: datetime | None = None
    source_published_at: datetime
    source_published_at_utc: datetime
    retrieved_at_utc: datetime
    source_timezone: str
    source_record_id: str
    revision_number: int = 1
    source_provider: str
    data_quality_status: str = "VERIFIED"
    raw_payload_reference: str
    payload_sha256: str
    is_missing: bool = False
    processing_version: str = STEP2_MACRO_PROCESSING_VERSION


def _month_end_for(obs_date: date) -> date:
    if obs_date.month == 12:
        return date(obs_date.year, 12, 31)
    return date(obs_date.year, obs_date.month + 1, 1) - timedelta(days=1)


def _compute_simple_return(prev_val: Decimal | None, curr_val: Decimal | None) -> float | None:
    if prev_val is None or curr_val is None or prev_val == 0:
        return None
    return float((curr_val - prev_val) / abs(prev_val))


def _save_bytes(store: RawPayloadStore, provider: str, subdir: str, content: bytes, ext: str) -> tuple[str, str]:
    sha = hashlib.sha256(content).hexdigest()
    day_dir = store.base_dir / provider / subdir / datetime.now(UTC).strftime("%Y-%m-%d")
    day_dir.mkdir(parents=True, exist_ok=True)
    target = day_dir / f"{sha}.{ext}"
    if not target.exists():
        target.write_bytes(content)
    return str(target), sha


def parse_fred_csv_observations(
    csv_text: str,
    spec: MacroFactorSpec,
    *,
    start_date: date,
    end_date: date,
    raw_ref: str,
    payload_sha256: str,
    retrieved_at_utc: datetime,
    vintage_date: date | None = None,
    revision_number: int = 1,
    provider_override: str | None = None,
) -> list[VintageObservationCandidate]:
    tz = ZoneInfo(spec.source_timezone)
    provider = provider_override or spec.source_provider
    reader = csv.reader(io.StringIO(csv_text))
    next(reader, None)
    parsed_rows: list[tuple[date, Decimal | None]] = []
    for row in reader:
        if len(row) < 2:
            continue
        try:
            obs_date = date.fromisoformat(row[0].strip())
        except ValueError:
            continue
        if obs_date < start_date or obs_date > end_date:
            continue
        raw_val = row[1].strip()
        if not raw_val or raw_val == ".":
            parsed_rows.append((obs_date, None))
            continue
        try:
            parsed_rows.append((obs_date, Decimal(raw_val)))
        except InvalidOperation:
            parsed_rows.append((obs_date, None))

    parsed_rows.sort(key=lambda pair: pair[0])
    results: list[VintageObservationCandidate] = []
    prev_val: Decimal | None = None
    for obs_date, val in parsed_rows:
        ret_1d = _compute_simple_return(prev_val, val)
        if val is not None:
            prev_val = val
        if vintage_date is not None:
            pub_local = datetime.combine(vintage_date, time(13, 30, 0), tzinfo=tz)
        else:
            base_date = _month_end_for(obs_date) if spec.frequency == "MONTHLY" else obs_date
            pub_date = base_date + timedelta(days=max(0, spec.publication_lag_days))
            pub_local = datetime.combine(pub_date, time(16, 0, 0), tzinfo=tz)
        pub_utc = pub_local.astimezone(UTC)
        dq = "MISSING" if val is None else ("REVISED" if revision_number > 1 else "VERIFIED")
        src_rec = f"{spec.factor_code}:{obs_date.isoformat()}:r{revision_number}"
        results.append(
            VintageObservationCandidate(
                factor_code=spec.factor_code,
                observation_date=obs_date,
                observation_value=val,
                return_1d=ret_1d,
                market_close_utc=None,
                source_published_at=pub_local,
                source_published_at_utc=pub_utc,
                retrieved_at_utc=retrieved_at_utc,
                source_timezone=spec.source_timezone,
                source_record_id=src_rec,
                revision_number=revision_number,
                source_provider=provider,
                data_quality_status=dq,
                raw_payload_reference=raw_ref,
                payload_sha256=payload_sha256,
                is_missing=val is None,
            )
        )
    return results


def parse_us_treasury_csv(
    csv_text: str,
    spec: MacroFactorSpec,
    *,
    column_name: str = "10 Yr",
    start_date: date,
    end_date: date,
    raw_ref: str,
    payload_sha256: str,
    retrieved_at_utc: datetime,
) -> list[VintageObservationCandidate]:
    tz = ZoneInfo(spec.source_timezone)
    reader = csv.DictReader(io.StringIO(csv_text))
    parsed_rows: list[tuple[date, Decimal | None]] = []
    for row in reader:
        raw_dt = (row.get("Date") or "").strip()
        if not raw_dt:
            continue
        try:
            obs_dt = datetime.strptime(raw_dt, "%m/%d/%Y").date()
        except ValueError:
            continue
        if obs_dt < start_date or obs_dt > end_date:
            continue
        raw_val = (row.get(column_name) or "").strip()
        if not raw_val:
            parsed_rows.append((obs_dt, None))
            continue
        try:
            parsed_rows.append((obs_dt, Decimal(raw_val)))
        except InvalidOperation:
            parsed_rows.append((obs_dt, None))

    parsed_rows.sort(key=lambda pair: pair[0])
    out: list[VintageObservationCandidate] = []
    prev_val: Decimal | None = None
    for obs_date, val in parsed_rows:
        ret_1d = _compute_simple_return(prev_val, val)
        if val is not None:
            prev_val = val
        market_close_local = datetime.combine(obs_date, time(16, 0, 0), tzinfo=tz)
        close_utc = market_close_local.astimezone(UTC)
        pub_local = datetime.combine(obs_date, time(18, 0, 0), tzinfo=tz)
        pub_utc = pub_local.astimezone(UTC)
        out.append(
            VintageObservationCandidate(
                factor_code=spec.factor_code,
                observation_date=obs_date,
                observation_value=val,
                return_1d=ret_1d,
                market_close_utc=close_utc,
                source_published_at=pub_local,
                source_published_at_utc=pub_utc,
                retrieved_at_utc=retrieved_at_utc,
                source_timezone=spec.source_timezone,
                source_record_id=f"US_TREASURY:{column_name}:{obs_date.isoformat()}:r1",
                revision_number=1,
                source_provider="us_treasury",
                data_quality_status="MISSING" if val is None else "VERIFIED",
                raw_payload_reference=raw_ref,
                payload_sha256=payload_sha256,
                is_missing=val is None,
            )
        )
    return out


class FredVintageIngestionAdapter:
    def __init__(
        self,
        *,
        payload_store: RawPayloadStore | None = None,
        http_client: httpx.Client | None = None,
        timeout_seconds: float = 20.0,
        retry_config: RetryConfig | None = None,
    ) -> None:
        settings = get_settings()
        self.payload_store = payload_store or RawPayloadStore(settings.raw_payload_dir)
        self.http_client = http_client
        self.timeout_seconds = timeout_seconds
        self.retry_config = retry_config or RetryConfig(max_attempts=3)

    def fetch_series(
        self,
        spec: MacroFactorSpec,
        *,
        start_date: date,
        end_date: date,
        vintage_dates: Sequence[date] | None = None,
    ) -> tuple[list[VintageObservationCandidate], list[str]]:
        if spec.source_provider == "fred_alfred" and vintage_dates:
            return self._fetch_alfred_vintages(
                spec,
                start_date=start_date,
                end_date=end_date,
                vintage_dates=vintage_dates,
            )
        url = f"{FREDGRAPH_CSV_URL}?id={spec.source_series_id}"
        return self._download_csv(
            spec,
            url=url,
            start_date=start_date,
            end_date=end_date,
            vintage_date=None,
            revision_number=1,
        )

    def _fetch_alfred_vintages(
        self,
        spec: MacroFactorSpec,
        *,
        start_date: date,
        end_date: date,
        vintage_dates: Sequence[date],
    ) -> tuple[list[VintageObservationCandidate], list[str]]:
        ordered_vintages = sorted(set(vintage_dates))
        all_rows: list[VintageObservationCandidate] = []
        issues: list[str] = []
        seen_latest_val: dict[date, Decimal | None] = {}
        next_rev_by_date: dict[date, int] = {}

        for v_date in ordered_vintages:
            url = f"{ALFREDGRAPH_CSV_URL}?id={spec.source_series_id}&vintage_date={v_date.isoformat()}"
            rows, v_issues = self._download_csv(
                spec,
                url=url,
                start_date=start_date,
                end_date=end_date,
                vintage_date=v_date,
                revision_number=1,
            )
            issues.extend(v_issues)
            for row in rows:
                obs_dt = row.observation_date
                if obs_dt not in seen_latest_val:
                    seen_latest_val[obs_dt] = row.observation_value
                    next_rev_by_date[obs_dt] = 2
                    all_rows.append(row)
                elif seen_latest_val[obs_dt] != row.observation_value:
                    rev_num = next_rev_by_date[obs_dt]
                    next_rev_by_date[obs_dt] = rev_num + 1
                    seen_latest_val[obs_dt] = row.observation_value
                    all_rows.append(
                        row.model_copy(
                            update={
                                "revision_number": rev_num,
                                "source_record_id": f"{spec.factor_code}:{obs_dt.isoformat()}:r{rev_num}",
                                "data_quality_status": "MISSING" if row.observation_value is None else "REVISED",
                            }
                        )
                    )
        return all_rows, issues

    def _download_csv(
        self,
        spec: MacroFactorSpec,
        *,
        url: str,
        start_date: date,
        end_date: date,
        vintage_date: date | None,
        revision_number: int,
    ) -> tuple[list[VintageObservationCandidate], list[str]]:
        own_client = self.http_client is None
        client = self.http_client or httpx.Client(
            headers={"User-Agent": "PiTResearch/2.0"},
            timeout=self.timeout_seconds,
        )
        try:
            resp, _ = request_with_retry(client, "GET", url, retry_config=self.retry_config)
            if resp.status_code != 200:
                return [], [f"{spec.factor_code}: HTTP {resp.status_code} from {url}"]
            raw_ref, sha = _save_bytes(self.payload_store, spec.source_provider, spec.factor_code, resp.content, "csv")
            retrieved_utc = datetime.now(UTC)
            rows = parse_fred_csv_observations(
                resp.text,
                spec,
                start_date=start_date,
                end_date=end_date,
                raw_ref=raw_ref,
                payload_sha256=sha,
                retrieved_at_utc=retrieved_utc,
                vintage_date=vintage_date,
                revision_number=revision_number,
            )
            return rows, []
        except Exception as exc:
            return [], [f"{spec.factor_code}: FRED/ALFRED fetch failed: {exc}"]
        finally:
            if own_client:
                client.close()


class YahooMacroIngestionAdapter:
    def __init__(self, *, payload_store: RawPayloadStore | None = None) -> None:
        settings = get_settings()
        self.payload_store = payload_store or RawPayloadStore(settings.raw_payload_dir)

    def fetch_series(
        self,
        spec: MacroFactorSpec,
        *,
        start_date: date,
        end_date: date,
    ) -> tuple[list[VintageObservationCandidate], list[str]]:
        def _download() -> Any:
            return yf.download(
                spec.source_series_id,
                start=start_date.isoformat(),
                end=(end_date + timedelta(days=1)).isoformat(),
                interval="1d",
                auto_adjust=False,
                progress=False,
                threads=False,
            )

        try:
            df: Any
            df, _ = execute_with_retry(_download, RetryConfig(max_attempts=3))
        except Exception as exc:
            return [], [f"{spec.factor_code}: Yahoo fetch failed ({exc})"]

        rows_json: list[dict[str, object]] = []
        parsed_pairs: list[tuple[date, Decimal]] = []
        if df is not None and not getattr(df, "empty", True):
            close_col: Any = df["Close"]
            if hasattr(close_col, "columns"):
                close_col = close_col.iloc[:, 0]
            for idx_val, px_val in close_col.items():
                obs_dt = idx_val.date() if hasattr(idx_val, "date") else date.fromisoformat(str(idx_val)[:10])
                if obs_dt < start_date or obs_dt > end_date:
                    continue
                try:
                    num = float(px_val)
                    if num != num:
                        continue
                    dec_px = Decimal(f"{num:.8f}")
                except (TypeError, ValueError, InvalidOperation):
                    continue
                parsed_pairs.append((obs_dt, dec_px))
                rows_json.append({"date": obs_dt.isoformat(), "close": str(dec_px)})

        if not parsed_pairs:
            return [], [f"{spec.factor_code}: empty Yahoo series for {spec.source_series_id}"]

        raw_bytes = json.dumps({"ticker": spec.source_series_id, "rows": rows_json}).encode("utf-8")
        raw_ref, sha = _save_bytes(self.payload_store, "yfinance", spec.factor_code, raw_bytes, "json")
        retrieved_utc = datetime.now(UTC)

        tz_name = ALLOWED_EXCHANGE_TIMEZONES.get(spec.market_calendar, spec.source_timezone)
        tz = ZoneInfo(tz_name)
        close_hour, close_min = (15, 30) if spec.market_calendar in ("XNSE", "XBOM") else (16, 0)

        parsed_pairs.sort(key=lambda pair: pair[0])
        out: list[VintageObservationCandidate] = []
        prev_px: Decimal | None = None
        for obs_dt, dec_px in parsed_pairs:
            ret_1d = _compute_simple_return(prev_px, dec_px)
            prev_px = dec_px
            close_local = datetime.combine(obs_dt, time(close_hour, close_min, 0), tzinfo=tz)
            close_utc = close_local.astimezone(UTC)
            out.append(
                VintageObservationCandidate(
                    factor_code=spec.factor_code,
                    observation_date=obs_dt,
                    observation_value=dec_px,
                    return_1d=ret_1d,
                    market_close_utc=close_utc,
                    source_published_at=close_local,
                    source_published_at_utc=close_utc,
                    retrieved_at_utc=retrieved_utc,
                    source_timezone=tz_name,
                    source_record_id=f"yfinance:{spec.source_series_id}:{obs_dt.isoformat()}",
                    revision_number=1,
                    source_provider="yfinance",
                    data_quality_status="VERIFIED",
                    raw_payload_reference=raw_ref,
                    payload_sha256=sha,
                    is_missing=False,
                )
            )
        return out, []


class UsTreasuryYieldIngestionAdapter:
    def __init__(
        self,
        *,
        payload_store: RawPayloadStore | None = None,
        http_client: httpx.Client | None = None,
        timeout_seconds: float = 20.0,
    ) -> None:
        settings = get_settings()
        self.payload_store = payload_store or RawPayloadStore(settings.raw_payload_dir)
        self.http_client = http_client
        self.timeout_seconds = timeout_seconds

    def fetch_10y_yield(
        self,
        *,
        start_date: date,
        end_date: date,
        spec: MacroFactorSpec | None = None,
    ) -> tuple[list[VintageObservationCandidate], list[str]]:
        target_spec = spec or get_factor_spec("US_10Y_YIELD")
        own_client = self.http_client is None
        client = self.http_client or httpx.Client(
            headers={"User-Agent": "PiTResearch/2.0"},
            timeout=self.timeout_seconds,
        )
        all_rows: list[VintageObservationCandidate] = []
        issues: list[str] = []
        try:
            for yr in range(start_date.year, end_date.year + 1):
                url = US_TREASURY_CSV_URL_TEMPLATE.format(year=yr)
                params = {
                    "type": "daily_treasury_yield_curve",
                    "field_tdr_date_value": str(yr),
                    "_format": "csv",
                }
                resp, _ = request_with_retry(
                    client,
                    "GET",
                    url,
                    params=params,
                    retry_config=RetryConfig(max_attempts=2),
                )
                if resp.status_code != 200:
                    issues.append(f"US_TREASURY {yr}: HTTP {resp.status_code}")
                    continue
                raw_ref, sha = _save_bytes(self.payload_store, "us_treasury", f"DGS10_{yr}", resp.content, "csv")
                all_rows.extend(
                    parse_us_treasury_csv(
                        resp.text,
                        target_spec,
                        column_name="10 Yr",
                        start_date=start_date,
                        end_date=end_date,
                        raw_ref=raw_ref,
                        payload_sha256=sha,
                        retrieved_at_utc=datetime.now(UTC),
                    )
                )
        except Exception as exc:
            issues.append(f"US_TREASURY fetch error: {exc}")
        finally:
            if own_client:
                client.close()
        return all_rows, issues


def upsert_vintage_observations(session: Session, rows: Sequence[VintageObservationCandidate]) -> int:
    for obs in rows:
        obs_id = uuid4()
        stmt = mysql_insert(MacroFactorObservation).values(
            obs_id=obs_id,
            observation_id=obs_id,
            factor_id=obs.factor_code,
            factor_code=obs.factor_code,
            observation_date=obs.observation_date,
            value=obs.observation_value,
            observation_value=obs.observation_value,
            return_1d=obs.return_1d,
            market_close_utc=obs.market_close_utc,
            source_published_at=obs.source_published_at,
            source_timezone=obs.source_timezone,
            published_at_utc=obs.source_published_at_utc,
            source_published_at_utc=obs.source_published_at_utc,
            retrieved_at_utc=obs.retrieved_at_utc,
            source_record_id=obs.source_record_id,
            revision_number=obs.revision_number,
            source_provider=obs.source_provider,
            data_quality_status=obs.data_quality_status,
            raw_payload_reference=obs.raw_payload_reference,
            payload_sha256=obs.payload_sha256,
            is_missing=obs.is_missing,
            processing_version=obs.processing_version,
        )
        session.execute(
            stmt.on_duplicate_key_update(
                value=stmt.inserted.value,
                observation_value=stmt.inserted.observation_value,
                return_1d=stmt.inserted.return_1d,
                market_close_utc=stmt.inserted.market_close_utc,
                source_published_at=stmt.inserted.source_published_at,
                published_at_utc=stmt.inserted.published_at_utc,
                source_published_at_utc=stmt.inserted.source_published_at_utc,
                retrieved_at_utc=stmt.inserted.retrieved_at_utc,
                data_quality_status=stmt.inserted.data_quality_status,
                raw_payload_reference=stmt.inserted.raw_payload_reference,
                payload_sha256=stmt.inserted.payload_sha256,
                is_missing=stmt.inserted.is_missing,
            )
        )
    session.flush()
    return len(rows)


def select_latest_vintages(
    rows: Sequence[MacroFactorObservation],
    as_of_utc: datetime,
) -> list[MacroFactorObservation]:
    cutoff = ensure_utc(as_of_utc)
    latest_by_date: dict[date, MacroFactorObservation] = {}
    for row in rows:
        pub = ensure_utc(row.source_published_at_utc)
        if pub > cutoff:
            continue
        prev = latest_by_date.get(row.observation_date)
        prev_pub = ensure_utc(prev.source_published_at_utc) if prev is not None else None
        if prev is None or (prev_pub is not None and (row.revision_number, pub) > (prev.revision_number, prev_pub)):
            latest_by_date[row.observation_date] = row
    return [latest_by_date[d] for d in sorted(latest_by_date)]


def query_observations_as_of(
    session: Session,
    factor_code: str,
    as_of_utc: datetime,
    *,
    source_provider: str | None = None,
) -> list[MacroFactorObservation]:
    cutoff = ensure_utc(as_of_utc)
    conds = [
        MacroFactorObservation.factor_code == factor_code,
        MacroFactorObservation.source_published_at_utc <= cutoff,
    ]
    if source_provider is not None:
        conds.append(MacroFactorObservation.source_provider == source_provider)
    rows = (
        session.execute(
            select(MacroFactorObservation)
            .where(and_(*conds))
            .order_by(MacroFactorObservation.observation_date.asc(), MacroFactorObservation.revision_number.asc())
        )
        .scalars()
        .all()
    )
    return select_latest_vintages(rows, cutoff)


def run_step2_factor_ingestion(
    session: Session,
    *,
    lookback_days: int = 730,
    factor_codes: Sequence[str] | None = None,
    alfred_vintage_dates: Sequence[date] | None = None,
    include_treasury_cross_check: bool = True,
) -> dict[str, object]:
    sync_macro_factor_registry(session)
    target_codes = set(factor_codes) if factor_codes is not None else None
    end_dt = datetime.now(UTC).date()
    start_dt = end_dt - timedelta(days=max(1, lookback_days))

    fred_adapter = FredVintageIngestionAdapter()
    yahoo_adapter = YahooMacroIngestionAdapter()
    treasury_adapter = UsTreasuryYieldIngestionAdapter()

    default_vintages = list(
        alfred_vintage_dates
        or (
            end_dt - timedelta(days=365),
            end_dt - timedelta(days=180),
            end_dt - timedelta(days=30),
            end_dt,
        )
    )
    total_obs = 0
    series_done = 0
    issues: list[str] = []

    from macro.factor_registry import STEP2_MACRO_FACTOR_CATALOG

    for spec in STEP2_MACRO_FACTOR_CATALOG:
        if target_codes is not None and spec.factor_code not in target_codes:
            continue
        if spec.frequency == "EVENT_DRIVEN" or spec.factor_category == "REVENUE_GEOGRAPHY":
            continue
        if spec.source_provider in ("fred_public_csv", "fred_alfred"):
            rows, s_issues = fred_adapter.fetch_series(
                spec,
                start_date=start_dt,
                end_date=end_dt,
                vintage_dates=default_vintages if spec.source_provider == "fred_alfred" else None,
            )
        elif spec.source_provider == "yfinance":
            rows, s_issues = yahoo_adapter.fetch_series(spec, start_date=start_dt, end_date=end_dt)
        else:
            rows, s_issues = [], []

        issues.extend(s_issues)
        if rows:
            total_obs += upsert_vintage_observations(session, rows)
            series_done += 1

    if include_treasury_cross_check and (target_codes is None or "US_10Y_YIELD" in target_codes):
        t_rows, t_issues = treasury_adapter.fetch_10y_yield(start_date=start_dt, end_date=end_dt)
        issues.extend(t_issues)
        if t_rows:
            total_obs += upsert_vintage_observations(session, t_rows)

    session.flush()
    return {
        "series_synced": series_done,
        "observations_upserted": total_obs,
        "start_date": start_dt.isoformat(),
        "end_date": end_dt.isoformat(),
        "issues": issues,
    }
