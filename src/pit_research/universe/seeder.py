from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID, uuid5

import httpx
import pandas as pd
import yfinance as yf
from sqlalchemy import select
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.orm import Session

from pit_research.config import get_settings
from pit_research.db.models import (
    Entity,
    EntityMetadataHistory,
    SecurityIdentifier,
    UniverseMembership,
)
from pit_research.db.temporal import ensure_utc
from pit_research.ingestion.base import RawPayloadStore, TokenBucketRateLimiter
from pit_research.ingestion.retry import RetryConfig, execute_with_retry, request_with_retry

UNIVERSE_NAMESPACE = UUID("8b7d4c4a-9e3c-4f2d-8f5b-6b7c8d9e0f10")
DEFAULT_UNIVERSE_NAME = "CROSS_MARKET_LIVE_V1"
SEC_TICKERS_URL = "https://www.sec.gov/files/company_tickers.json"
SEC_SUBMISSIONS_URL = "https://data.sec.gov/submissions/CIK{cik10}.json"


@dataclass(frozen=True, slots=True)
class UsTarget:
    ticker: str
    fallback_exchange: str
    entity_type: str = "EQUITY"
    delisted_cik: str | None = None


@dataclass(frozen=True, slots=True)
class IndiaTarget:
    yahoo_symbol: str
    exchange: str
    bse_scrip: str | None = None
    entity_type: str = "EQUITY"


US_WATCHLIST: tuple[UsTarget, ...] = (
    UsTarget(ticker="SPY", fallback_exchange="XNYS", entity_type="ETF", delisted_cik="0000884394"),
    UsTarget(ticker="AAPL", fallback_exchange="XNAS"),
    UsTarget(ticker="MSFT", fallback_exchange="XNAS"),
    UsTarget(ticker="META", fallback_exchange="XNAS"),
    UsTarget(ticker="TWTR", fallback_exchange="XNYS", delisted_cik="0001418091"),
    UsTarget(ticker="SIVB", fallback_exchange="XNAS", delisted_cik="0000719739"),
)

INDIA_WATCHLIST: tuple[IndiaTarget, ...] = (
    IndiaTarget(yahoo_symbol="^NSEI", exchange="XNSE", bse_scrip=None, entity_type="INDEX"),
    IndiaTarget(yahoo_symbol="RELIANCE.NS", exchange="XNSE", bse_scrip="500325"),
    IndiaTarget(yahoo_symbol="TCS.NS", exchange="XNSE", bse_scrip="532540"),
    IndiaTarget(yahoo_symbol="HDFCBANK.NS", exchange="XNSE", bse_scrip="500180"),
)


def deterministic_id(key: str) -> UUID:
    return uuid5(UNIVERSE_NAMESPACE, key)


def _sec_exchange_to_mic(sec_exch: str | None, fallback: str) -> str:
    if not sec_exch:
        return fallback
    norm = sec_exch.strip().upper()
    if norm in ("NASDAQ", "XNAS", "NGS", "NCM", "NGM"):
        return "XNAS"
    if norm in ("NYSE", "XNYS", "ARCA", "ARCX"):
        return "XNYS"
    return fallback


def _parse_sec_iso(raw: str | None) -> datetime | None:
    if not raw:
        return None
    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        return ensure_utc(dt)
    except ValueError:
        return None


def _normalize_former_name_intervals(
    former_names: list[dict[str, Any]],
    current_name: str,
    retrieved_at: datetime,
) -> list[tuple[str, datetime, datetime | None]]:
    raw_spans: list[tuple[str, datetime, datetime]] = []
    for item in former_names:
        nm = str(item.get("name") or "").strip()
        f_dt = _parse_sec_iso(item.get("from"))
        t_dt = _parse_sec_iso(item.get("to"))
        if nm and f_dt is not None and t_dt is not None and t_dt > f_dt:
            raw_spans.append((nm, f_dt, t_dt))
    raw_spans.sort(key=lambda x: x[1])

    clean: list[tuple[str, datetime, datetime | None]] = []
    for nm, f_dt, t_dt in raw_spans:
        if clean:
            _, _, prev_t = clean[-1]
            assert prev_t is not None
            if f_dt < prev_t:
                f_dt = prev_t
            if t_dt <= f_dt:
                continue
        clean.append((nm, f_dt, t_dt))

    cur_start = clean[-1][2] if clean and clean[-1][2] is not None else datetime(1990, 1, 1, tzinfo=UTC)
    if cur_start >= retrieved_at:
        cur_start = retrieved_at
    clean.append((current_name, cur_start, None))
    return clean


def _find_delisting_date(submissions: dict[str, Any]) -> datetime | None:
    recent = submissions.get("filings", {}).get("recent", {})
    forms = recent.get("form", [])
    acc_dts = recent.get("acceptanceDateTime", [])
    for idx, form in enumerate(forms):
        if str(form).startswith("25"):
            raw = acc_dts[idx] if idx < len(acc_dts) else None
            dt = _parse_sec_iso(raw)
            if dt is not None:
                return dt
    return None


def _earliest_sec_filing_date(submissions: dict[str, Any], fallback: datetime) -> datetime:
    recent = submissions.get("filings", {}).get("recent", {})
    dates = recent.get("filingDate", [])
    parsed: list[datetime] = []
    for d in dates:
        if isinstance(d, str) and d.strip():
            try:
                parsed.append(datetime.fromisoformat(d.strip()).replace(tzinfo=UTC))
            except ValueError:
                continue
    return min(parsed) if parsed else fallback


def _resolve_existing_entity_id(
    session: Session,
    cik10: str | None,
    source_provider: str,
    source_record_id: str,
    default_eid: UUID,
    ticker: str | None = None,
    exchange: str | None = None,
) -> UUID:
    if cik10:
        found = session.execute(select(Entity.entity_id).where(Entity.cik == cik10)).scalar_one_or_none()
        if found is not None:
            return found
    found = session.execute(
        select(Entity.entity_id).where(
            Entity.source_provider == source_provider,
            Entity.source_record_id == source_record_id,
        )
    ).scalar_one_or_none()
    if found is not None:
        return found
    if ticker and exchange:
        found_ident = (
            session.execute(
                select(SecurityIdentifier.entity_id)
                .where(SecurityIdentifier.ticker == ticker, SecurityIdentifier.exchange == exchange)
                .order_by(SecurityIdentifier.valid_to.is_(None).desc(), SecurityIdentifier.valid_from.desc())
            )
            .scalars()
            .first()
        )
        if found_ident is not None:
            return found_ident
    return default_eid


def fetch_sec_ticker_to_cik_map(
    client: httpx.Client,
    store: RawPayloadStore,
    limiter: TokenBucketRateLimiter,
) -> dict[str, str]:
    resp, _ = request_with_retry(client, "GET", SEC_TICKERS_URL, rate_limiter=limiter)
    payload = resp.json()
    store.save_json("sec_edgar", "company_tickers", payload)
    mapping: dict[str, str] = {}
    for entry in payload.values():
        t = str(entry.get("ticker") or "").strip().upper()
        cik_int = entry.get("cik_str")
        if t and cik_int is not None:
            mapping[t] = str(cik_int).zfill(10)
    return mapping


def seed_live_universe(
    session: Session,
    universe_name: str = DEFAULT_UNIVERSE_NAME,
    raw_payload_dir: Path | None = None,
    sec_user_agent: str | None = None,
    processing_version: str = "0.1.0",
) -> dict[str, int]:
    settings = get_settings()
    store = RawPayloadStore(raw_payload_dir or settings.raw_payload_dir)
    ua = sec_user_agent or settings.sec_user_agent
    limiter = TokenBucketRateLimiter(settings.sec_rate_limit_rps)
    now_utc = datetime.now(UTC)

    entity_rows: list[dict[str, Any]] = []
    meta_rows: list[dict[str, Any]] = []
    id_rows: list[dict[str, Any]] = []
    mem_rows: list[dict[str, Any]] = []

    with httpx.Client(
        timeout=settings.http_timeout_seconds,
        headers={"User-Agent": ua, "Accept": "application/json"},
    ) as client:
        ticker_to_cik = fetch_sec_ticker_to_cik_map(client, store, limiter)

        for target in US_WATCHLIST:
            resolved_cik = ticker_to_cik.get(target.ticker.upper()) or target.delisted_cik
            if not resolved_cik:
                raise LookupError(f"Could not resolve SEC CIK for {target.ticker} from live company_tickers.json.")
            cik10 = resolved_cik.zfill(10)
            resp, _ = request_with_retry(
                client,
                "GET",
                SEC_SUBMISSIONS_URL.format(cik10=cik10),
                rate_limiter=limiter,
            )
            sub = resp.json()
            raw_ref, _ = store.save_json("sec_edgar", f"entity_submissions_{cik10}", sub)

            legal_name = str(sub.get("name") or target.ticker).strip()
            tickers = [str(t).strip() for t in (sub.get("tickers") or []) if t]
            exchanges = [str(e).strip() for e in (sub.get("exchanges") or []) if e]
            sector = str(sub.get("sicDescription") or "Unknown").strip()
            delist_dt = _find_delisting_date(sub) if (target.entity_type == "EQUITY" and len(tickers) == 0) else None
            is_delisted = (target.entity_type == "EQUITY") and (len(tickers) == 0)
            status = "DELISTED" if is_delisted else "ACTIVE"
            primary_ticker = tickers[0] if tickers else target.ticker
            primary_exchange = _sec_exchange_to_mic(exchanges[0] if exchanges else None, target.fallback_exchange)

            eid = _resolve_existing_entity_id(
                session,
                cik10=cik10,
                source_provider="sec_edgar",
                source_record_id=f"CIK{cik10}",
                default_eid=deterministic_id(f"sec:cik:{cik10}"),
                ticker=primary_ticker,
                exchange=primary_exchange,
            )
            entity_rows.append(
                {
                    "entity_id": eid,
                    "entity_type": target.entity_type,
                    "primary_country": "US",
                    "legal_name": legal_name,
                    "country": "US",
                    "sector": sector,
                    "status": status,
                    "cik": cik10,
                    "isin": None,
                    "cin": None,
                    "created_at_utc": now_utc,
                    "updated_at": now_utc,
                    "source_provider": "sec_edgar",
                    "source_record_id": f"CIK{cik10}",
                    "retrieved_at_utc": now_utc,
                    "raw_payload_ref": raw_ref,
                    "processing_version": processing_version,
                }
            )

            name_intervals = _normalize_former_name_intervals(
                sub.get("formerNames") or [],
                legal_name,
                now_utc,
            )
            for idx, (nm, vf, vt) in enumerate(name_intervals):
                is_last = idx == len(name_intervals) - 1
                meta_rows.append(
                    {
                        "id": deterministic_id(f"meta:{eid}:{vf.isoformat()}"),
                        "entity_id": eid,
                        "legal_name": nm,
                        "sector": sector,
                        "industry": sub.get("sic"),
                        "listing_status": status if is_last else "ACTIVE",
                        "delisted_reason": "SEC Form 25 / no active exchange ticker"
                        if (is_last and is_delisted)
                        else None,
                        "primary_exchange": primary_exchange,
                        "currency": "USD",
                        "valid_from": vf,
                        "valid_to": vt,
                        "source_provider": "sec_edgar",
                        "source_record_id": f"CIK{cik10}-meta-{vf.date().isoformat()}",
                        "source_published_at": vf,
                        "source_timezone": "America/New_York",
                        "retrieved_at_utc": now_utc,
                        "raw_payload_ref": raw_ref,
                        "processing_version": processing_version,
                        "data_quality_status": "VERIFIED",
                    }
                )

            id_start = name_intervals[0][1]
            id_end = delist_dt if (delist_dt is not None and delist_dt > id_start) else None
            id_rows.append(
                {
                    "identifier_id": deterministic_id(f"ident:{eid}:{primary_exchange}:{primary_ticker}"),
                    "entity_id": eid,
                    "isin": None,
                    "ticker": primary_ticker,
                    "cik": cik10,
                    "exchange": primary_exchange,
                    "valid_from": id_start,
                    "valid_to": id_end,
                    "created_at": now_utc,
                    "source_provider": "sec_edgar",
                    "source_record_id": f"CIK{cik10}-{primary_ticker}",
                    "raw_payload_ref": raw_ref,
                    "processing_version": processing_version,
                    "data_quality_status": "VERIFIED",
                }
            )

            if target.entity_type == "EQUITY":
                mem_start = min(id_start, _earliest_sec_filing_date(sub, id_start))
                if delist_dt is not None and delist_dt > mem_start:
                    mem_rows.append(
                        {
                            "id": deterministic_id(f"mem:{universe_name}:{eid}:inc"),
                            "universe_name": universe_name,
                            "entity_id": eid,
                            "market": "US",
                            "membership_status": "INCLUDED",
                            "reason": "SEC EDGAR active registrant prior to Form 25 delisting",
                            "valid_from": mem_start,
                            "valid_to": delist_dt,
                            "source_provider": "sec_edgar",
                            "source_record_id": f"{universe_name}-CIK{cik10}-inc",
                            "retrieved_at_utc": now_utc,
                            "raw_payload_ref": raw_ref,
                            "processing_version": processing_version,
                        }
                    )
                    mem_rows.append(
                        {
                            "id": deterministic_id(f"mem:{universe_name}:{eid}:del"),
                            "universe_name": universe_name,
                            "entity_id": eid,
                            "market": "US",
                            "membership_status": "DELISTED",
                            "reason": "Delisted per SEC EDGAR submissions",
                            "valid_from": delist_dt,
                            "valid_to": None,
                            "source_provider": "sec_edgar",
                            "source_record_id": f"{universe_name}-CIK{cik10}-del",
                            "retrieved_at_utc": now_utc,
                            "raw_payload_ref": raw_ref,
                            "processing_version": processing_version,
                        }
                    )
                else:
                    mem_rows.append(
                        {
                            "id": deterministic_id(f"mem:{universe_name}:{eid}:act"),
                            "universe_name": universe_name,
                            "entity_id": eid,
                            "market": "US",
                            "membership_status": "DELISTED" if is_delisted else "INCLUDED",
                            "reason": "Live SEC EDGAR registrant",
                            "valid_from": mem_start,
                            "valid_to": None,
                            "source_provider": "sec_edgar",
                            "source_record_id": f"{universe_name}-CIK{cik10}",
                            "retrieved_at_utc": now_utc,
                            "raw_payload_ref": raw_ref,
                            "processing_version": processing_version,
                        }
                    )

    yf_retry = RetryConfig(max_attempts=4, base_delay_seconds=1.0, max_delay_seconds=16.0)
    for in_target in INDIA_WATCHLIST:
        def _fetch_yf(sym: str = in_target.yahoo_symbol) -> tuple[dict[str, Any], pd.DataFrame]:
            t = yf.Ticker(sym)
            return (t.info or {}), t.history(period="max", auto_adjust=False)

        (info, hist_max), _ = execute_with_retry(_fetch_yf, config=yf_retry)
        raw_ref, _ = store.save_json("yfinance", f"entity_info_{in_target.yahoo_symbol}", info)
        legal_name = str(info.get("longName") or info.get("shortName") or in_target.yahoo_symbol).strip()
        sector = str(info.get("sector") or ("Index" if in_target.entity_type == "INDEX" else "Unknown")).strip()
        currency = str(info.get("currency") or "INR").strip()
        nse_ticker = (
            in_target.yahoo_symbol
            if in_target.yahoo_symbol.startswith("^")
            else in_target.yahoo_symbol.removesuffix(".NS")
        )
        if hist_max is not None and not hist_max.empty:
            first_ts = (
                pd.Timestamp(hist_max.index[0]).tz_convert("UTC")
                if pd.Timestamp(hist_max.index[0]).tzinfo
                else pd.Timestamp(hist_max.index[0], tz="UTC")
            )
            start_dt = first_ts.to_pydatetime()
        else:
            start_dt = now_utc

        eid = _resolve_existing_entity_id(
            session,
            cik10=None,
            source_provider="yfinance",
            source_record_id=in_target.yahoo_symbol,
            default_eid=deterministic_id(f"yf:in:{in_target.yahoo_symbol}"),
            ticker=nse_ticker,
            exchange=in_target.exchange,
        )
        entity_rows.append(
            {
                "entity_id": eid,
                "entity_type": in_target.entity_type,
                "primary_country": "IN",
                "legal_name": legal_name,
                "country": "IN",
                "sector": sector,
                "status": "ACTIVE",
                "cik": None,
                "isin": None,
                "cin": None,
                "created_at_utc": now_utc,
                "updated_at": now_utc,
                "source_provider": "yfinance",
                "source_record_id": in_target.yahoo_symbol,
                "retrieved_at_utc": now_utc,
                "raw_payload_ref": raw_ref,
                "processing_version": processing_version,
            }
        )
        meta_rows.append(
            {
                "id": deterministic_id(f"meta:{eid}:base"),
                "entity_id": eid,
                "legal_name": legal_name,
                "sector": sector,
                "industry": info.get("industry"),
                "listing_status": "ACTIVE",
                "delisted_reason": None,
                "primary_exchange": in_target.exchange,
                "currency": currency,
                "valid_from": start_dt,
                "valid_to": None,
                "source_provider": "yfinance",
                "source_record_id": f"{in_target.yahoo_symbol}-meta",
                "source_published_at": start_dt,
                "source_timezone": "Asia/Kolkata",
                "retrieved_at_utc": now_utc,
                "raw_payload_ref": raw_ref,
                "processing_version": processing_version,
                "data_quality_status": "VERIFIED",
            }
        )
        id_rows.append(
            {
                "identifier_id": deterministic_id(f"ident:{eid}:XNSE:{nse_ticker}"),
                "entity_id": eid,
                "isin": None,
                "ticker": nse_ticker,
                "cik": None,
                "exchange": "XNSE",
                "valid_from": start_dt,
                "valid_to": None,
                "created_at": now_utc,
                "source_provider": "yfinance",
                "source_record_id": f"{nse_ticker}-XNSE",
                "raw_payload_ref": raw_ref,
                "processing_version": processing_version,
                "data_quality_status": "VERIFIED",
            }
        )
        if in_target.bse_scrip is not None:
            id_rows.append(
                {
                    "identifier_id": deterministic_id(f"ident:{eid}:XBOM:{in_target.bse_scrip}"),
                    "entity_id": eid,
                    "isin": None,
                    "ticker": in_target.bse_scrip,
                    "cik": None,
                    "exchange": "XBOM",
                    "valid_from": start_dt,
                    "valid_to": None,
                    "created_at": now_utc,
                    "source_provider": "yfinance",
                    "source_record_id": f"{in_target.bse_scrip}-XBOM",
                    "raw_payload_ref": raw_ref,
                    "processing_version": processing_version,
                    "data_quality_status": "VERIFIED",
                }
            )
        if in_target.entity_type == "EQUITY":
            mem_rows.append(
                {
                    "id": deterministic_id(f"mem:{universe_name}:{eid}"),
                    "universe_name": universe_name,
                    "entity_id": eid,
                    "market": "IN",
                    "membership_status": "INCLUDED",
                    "reason": "Live Yahoo Finance NSE equity",
                    "valid_from": start_dt,
                    "valid_to": None,
                    "source_provider": "yfinance",
                    "source_record_id": f"{universe_name}-{nse_ticker}",
                    "retrieved_at_utc": now_utc,
                    "raw_payload_ref": raw_ref,
                    "processing_version": processing_version,
                }
            )

    ent_stmt = mysql_insert(Entity).values(entity_rows)
    session.execute(
        ent_stmt.on_duplicate_key_update(
            legal_name=ent_stmt.inserted.legal_name,
            country=ent_stmt.inserted.country,
            sector=ent_stmt.inserted.sector,
            status=ent_stmt.inserted.status,
            updated_at=ent_stmt.inserted.updated_at,
            cik=ent_stmt.inserted.cik,
            raw_payload_ref=ent_stmt.inserted.raw_payload_ref,
            retrieved_at_utc=ent_stmt.inserted.retrieved_at_utc,
            processing_version=ent_stmt.inserted.processing_version,
        )
    )

    all_seeder_eids = [r["entity_id"] for r in entity_rows]
    existing_meta_eids = set(
        session.execute(
            select(EntityMetadataHistory.entity_id).where(
                EntityMetadataHistory.entity_id.in_(all_seeder_eids),
                EntityMetadataHistory.id.notin_([r["id"] for r in meta_rows]),
            )
        )
        .scalars()
        .all()
    )
    meta_rows_to_upsert = [r for r in meta_rows if r["entity_id"] not in existing_meta_eids]
    if meta_rows_to_upsert:
        meta_stmt = mysql_insert(EntityMetadataHistory).values(meta_rows_to_upsert)
        session.execute(
            meta_stmt.on_duplicate_key_update(
                legal_name=meta_stmt.inserted.legal_name,
                listing_status=meta_stmt.inserted.listing_status,
                valid_to=meta_stmt.inserted.valid_to,
                raw_payload_ref=meta_stmt.inserted.raw_payload_ref,
                retrieved_at_utc=meta_stmt.inserted.retrieved_at_utc,
                processing_version=meta_stmt.inserted.processing_version,
            )
        )

    existing_id_pairs = set(
        session.execute(
            select(SecurityIdentifier.entity_id, SecurityIdentifier.exchange).where(
                SecurityIdentifier.entity_id.in_(all_seeder_eids),
                SecurityIdentifier.identifier_id.notin_([r["identifier_id"] for r in id_rows]),
            )
        ).all()
    )
    id_rows_to_upsert = [r for r in id_rows if (r["entity_id"], r["exchange"]) not in existing_id_pairs]
    if id_rows_to_upsert:
        id_stmt = mysql_insert(SecurityIdentifier).values(id_rows_to_upsert)
        session.execute(
            id_stmt.on_duplicate_key_update(
                ticker=id_stmt.inserted.ticker,
                cik=id_stmt.inserted.cik,
                valid_to=id_stmt.inserted.valid_to,
                raw_payload_ref=id_stmt.inserted.raw_payload_ref,
                processing_version=id_stmt.inserted.processing_version,
            )
        )

    mem_stmt = mysql_insert(UniverseMembership).values(mem_rows)
    session.execute(
        mem_stmt.on_duplicate_key_update(
            membership_status=mem_stmt.inserted.membership_status,
            valid_to=mem_stmt.inserted.valid_to,
            raw_payload_ref=mem_stmt.inserted.raw_payload_ref,
            retrieved_at_utc=mem_stmt.inserted.retrieved_at_utc,
            processing_version=mem_stmt.inserted.processing_version,
        )
    )

    return {
        "entities": len(entity_rows),
        "metadata_intervals": len(meta_rows),
        "identifiers": len(id_rows),
        "memberships": len(mem_rows),
    }
