import csv
import io
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any
from uuid import UUID, uuid5

import httpx
import pandas as pd
import yfinance as yf

from pit_research.config import get_settings
from pit_research.db.temporal import ensure_utc
from pit_research.ingestion.base import RawPayloadStore, TokenBucketRateLimiter
from pit_research.ingestion.retry import RetryConfig, execute_with_retry, request_with_retry
from pit_research.universe.definitions import (
    GICS_TO_SPDR_ETF,
    NIFTY50_PRIORITY_SYMBOLS,
    NSE_INDUSTRY_TO_NIFTY_INDEX,
    SANDBOX_48_UNIVERSE_NAME,
    SP500_PRIORITY_SYMBOLS,
    CorporateActionSpec,
    DistressedTargetSpec,
    EntityRecordSpec,
    IdentifierIntervalSpec,
    MembershipIntervalSpec,
    MetadataIntervalSpec,
    MissingIdentifierEntry,
    UniverseBundle,
)

UNIVERSE_48_NS = UUID("5e8d2a19-71c3-4b88-9e24-2c1d9e0f4800")

NIFTY50_CSV_URL = "https://archives.nseindia.com/content/indices/ind_nifty50list.csv"
NSE_EQUITY_L_URL = "https://archives.nseindia.com/content/equities/EQUITY_L.csv"
SP500_WIKI_URL = "https://en.wikipedia.org/wiki/List_of_S%26P_500_companies"
SEC_TICKERS_URL = "https://www.sec.gov/files/company_tickers.json"
SEC_SUBMISSIONS_URL = "https://data.sec.gov/submissions/CIK{cik10}.json"
FDIC_FAILURES_URL = "https://api.fdic.gov/banks/failures?sort_by=FAILDATE&sort_order=DESC&limit=30"
WIKI_SUMMARY_URL = "https://en.wikipedia.org/api/rest_v1/page/summary/{title}"

DISTRESSED_SPECS: tuple[DistressedTargetSpec, ...] = (
    DistressedTargetSpec(
        key="us_sivb",
        market="US",
        exchange="XNAS",
        ticker="SIVB",
        cik="0000719739",
        fdic_name="SILICON VALLEY",
        yahoo_symbol="SIVB",
        action_type="DELISTING",
        announced_at_utc=datetime(2023, 3, 10, 17, 0, tzinfo=UTC),
        effective_at_utc=datetime(2023, 3, 28, 13, 30, tzinfo=UTC),
        final_status="DELISTED",
        distress_note="FDIC receivership (2023-03-10) and Nasdaq delisting (2023-03-28)",
    ),
    DistressedTargetSpec(
        key="us_frc",
        market="US",
        exchange="XNYS",
        ticker="FRC",
        cik="0001132979",
        fdic_name="FIRST REPUBLIC BANK",
        yahoo_symbol="FRC",
        successor_ticker="JPM",
        action_type="ACQUISITION",
        announced_at_utc=datetime(2023, 5, 1, 11, 0, tzinfo=UTC),
        effective_at_utc=datetime(2023, 5, 1, 13, 30, tzinfo=UTC),
        final_status="ACQUIRED",
        distress_note="FDIC seizure and acquisition by JPMorgan Chase Bank, N.A.",
    ),
    DistressedTargetSpec(
        key="us_bbby",
        market="US",
        exchange="XNAS",
        ticker="BBBY",
        cik="0000886158",
        yahoo_symbol="BBBY",
        action_type="DELISTING",
        announced_at_utc=datetime(2023, 4, 23, 12, 0, tzinfo=UTC),
        effective_at_utc=datetime(2023, 5, 3, 13, 30, tzinfo=UTC),
        final_status="DELISTED",
        distress_note="Chapter 11 filing (2023-04-23) and SEC Form 25 Nasdaq delisting",
    ),
    DistressedTargetSpec(
        key="us_twtr",
        market="US",
        exchange="XNYS",
        ticker="TWTR",
        cik="0001418091",
        yahoo_symbol="TWTR",
        action_type="ACQUISITION",
        announced_at_utc=datetime(2022, 4, 25, 19, 0, tzinfo=UTC),
        effective_at_utc=datetime(2022, 11, 8, 14, 30, tzinfo=UTC),
        final_status="ACQUIRED",
        distress_note="Taken private by X Holdings Corp / NYSE delisting",
    ),
    DistressedTargetSpec(
        key="in_yesbank",
        market="IN",
        exchange="XNSE",
        ticker="YESBANK",
        wiki_title="Yes_Bank",
        yahoo_symbol="YESBANK.NS",
        action_type="RECONSTRUCTION",
        announced_at_utc=datetime(2020, 3, 6, 12, 0, tzinfo=UTC),
        effective_at_utc=datetime(2020, 3, 13, 3, 45, tzinfo=UTC),
        final_status="RECONSTRUCTED",
        remained_listed=True,
        distress_note="Yes Bank Limited Reconstruction Scheme, 2020 (remained listed on NSE/BSE)",
    ),
    DistressedTargetSpec(
        key="in_dhfl",
        market="IN",
        exchange="XNSE",
        ticker="DHFL",
        wiki_title="Dewan_Housing_Finance_Corporation",
        yahoo_symbol="DHFL.NS",
        action_type="RESTRUCTURING",
        announced_at_utc=datetime(2021, 6, 7, 10, 0, tzinfo=UTC),
        effective_at_utc=datetime(2021, 9, 30, 3, 45, tzinfo=UTC),
        final_status="DELISTED",
        distress_note="IBC CIRP resolution & Piramal Capital reverse merger / delisting",
    ),
    DistressedTargetSpec(
        key="in_jetairways",
        market="IN",
        exchange="XNSE",
        ticker="JETAIRWAYS",
        wiki_title="Jet_Airways",
        yahoo_symbol="JETAIRWAYS.NS",
        action_type="RESTRUCTURING",
        announced_at_utc=datetime(2019, 4, 17, 14, 0, tzinfo=UTC),
        effective_at_utc=datetime(2024, 11, 7, 3, 45, tzinfo=UTC),
        final_status="SUSPENDED",
        distress_note="Operations suspended (2019-04-17); NCLT/Supreme Court liquidation order (2024-11-07)",
    ),
    DistressedTargetSpec(
        key="in_hdfc",
        market="IN",
        exchange="XNSE",
        ticker="HDFC",
        wiki_title="Housing_Development_Finance_Corporation",
        yahoo_symbol="HDFC.NS",
        successor_ticker="HDFCBANK",
        action_type="MERGER",
        announced_at_utc=datetime(2022, 4, 4, 3, 45, tzinfo=UTC),
        effective_at_utc=datetime(2023, 7, 13, 3, 45, tzinfo=UTC),
        final_status="MERGED",
        distress_note="Amalgamated into HDFC Bank Limited effective July 2023",
    ),
)


def _uuid(key: str) -> UUID:
    return uuid5(UNIVERSE_48_NS, key)


def _parse_sec_iso(raw: str | None) -> datetime | None:
    if not raw:
        return None
    try:
        return ensure_utc(datetime.fromisoformat(raw.replace("Z", "+00:00")))
    except ValueError:
        return None


def _sec_exchange_to_mic(sec_exch: str | None, fallback: str) -> str:
    if not sec_exch:
        return fallback
    norm = sec_exch.strip().upper()
    if norm in ("NASDAQ", "XNAS", "NGS", "NCM", "NGM"):
        return "XNAS"
    if norm in ("NYSE", "XNYS", "ARCA", "ARCX"):
        return "XNYS"
    return fallback


def _normalize_former_names(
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


def _earliest_sec_date(submissions: dict[str, Any], fallback: datetime) -> datetime:
    dates = submissions.get("filings", {}).get("recent", {}).get("filingDate", [])
    parsed: list[datetime] = []
    for d in dates:
        if isinstance(d, str) and d.strip():
            try:
                parsed.append(datetime.fromisoformat(d.strip()).replace(tzinfo=UTC))
            except ValueError:
                continue
    return min(parsed) if parsed else fallback


def _extract_form25_dt(submissions: dict[str, Any]) -> datetime | None:
    recent = submissions.get("filings", {}).get("recent", {})
    forms = recent.get("form", [])
    acc_dts = recent.get("acceptanceDateTime", [])
    for idx, form in enumerate(forms):
        if str(form).startswith("25"):
            dt = _parse_sec_iso(acc_dts[idx] if idx < len(acc_dts) else None)
            if dt is not None:
                return dt
    return None


def _parse_nse_listing_date(raw: str | None) -> date | None:
    if not raw or not raw.strip():
        return None
    for fmt in ("%d-%b-%Y", "%Y-%m-%d"):
        try:
            return datetime.strptime(raw.strip(), fmt).date()
        except ValueError:
            continue
    return None


def discover_sandbox_universe_48(
    universe_name: str = SANDBOX_48_UNIVERSE_NAME,
    raw_payload_dir: Path | None = None,
    sec_user_agent: str | None = None,
) -> UniverseBundle:
    settings = get_settings()
    store = RawPayloadStore(raw_payload_dir or settings.raw_payload_dir)
    ua = sec_user_agent or settings.sec_user_agent
    limiter = TokenBucketRateLimiter(settings.sec_rate_limit_rps)
    now_utc = datetime.now(UTC)

    entities: list[EntityRecordSpec] = []
    meta_rows: list[MetadataIntervalSpec] = []
    id_rows: list[IdentifierIntervalSpec] = []
    mem_rows: list[MembershipIntervalSpec] = []
    ca_rows: list[CorporateActionSpec] = []
    missing_ids: list[MissingIdentifierEntry] = []
    ticker_to_eid: dict[str, UUID] = {}

    with httpx.Client(
        timeout=settings.http_timeout_seconds,
        headers={"User-Agent": ua, "Accept": "*/*"},
        follow_redirects=True,
    ) as client:
        retry_cfg = RetryConfig(max_attempts=4, base_delay_seconds=1.0, max_delay_seconds=16.0)
        n50_resp, _ = request_with_retry(client, "GET", NIFTY50_CSV_URL, retry_config=retry_cfg)
        n50_ref, _ = store.save_bytes("nse_archives", "ind_nifty50list", n50_resp.content, ext="csv")
        n50_rows = {r["Symbol"].strip(): r for r in csv.DictReader(io.StringIO(n50_resp.text))}

        eq_resp, _ = request_with_retry(client, "GET", NSE_EQUITY_L_URL, retry_config=retry_cfg)
        eq_ref, _ = store.save_bytes("nse_archives", "EQUITY_L", eq_resp.content, ext="csv")
        eq_rows = {
            r["SYMBOL"].strip(): {k.strip(): v.strip() for k, v in r.items()}
            for r in csv.DictReader(io.StringIO(eq_resp.text))
        }

        selected_in: list[str] = [s for s in NIFTY50_PRIORITY_SYMBOLS if s in n50_rows]
        for s in n50_rows:
            if len(selected_in) >= 20:
                break
            if s not in selected_in:
                selected_in.append(s)
        selected_in = selected_in[:20]

        for sym in selected_in:
            n_row = n50_rows[sym]
            eq_row = eq_rows.get(sym, {})
            legal_name = (eq_row.get("NAME OF COMPANY") or n_row.get("Company Name") or sym).strip()
            isin = (n_row.get("ISIN Code") or eq_row.get("ISIN NUMBER") or "").strip() or None
            industry = (n_row.get("Industry") or "").strip() or None
            sectoral_idx = NSE_INDUSTRY_TO_NIFTY_INDEX.get(industry or "", "NIFTY 50")
            list_date = _parse_nse_listing_date(eq_row.get("DATE OF LISTING"))
            valid_from = (
                datetime(list_date.year, list_date.month, list_date.day, 3, 45, tzinfo=UTC)
                if list_date is not None
                else now_utc
            )
            eid = _uuid(f"entity:IN:XNSE:{sym}")
            ticker_to_eid[sym] = eid

            missing_fields: list[str] = []
            if isin is None:
                missing_fields.append("isin")
            if list_date is None:
                missing_fields.append("listing_date")
            if missing_fields:
                missing_ids.append(
                    MissingIdentifierEntry(
                        entity_id=eid,
                        ticker=sym,
                        market="IN",
                        cohort="ACTIVE_IN",
                        missing_fields=missing_fields,
                        reason="Unavailable in live NSE ind_nifty50list.csv / EQUITY_L.csv",
                    )
                )

            entities.append(
                EntityRecordSpec(
                    entity_id=eid,
                    cohort="ACTIVE_IN",
                    primary_country="IN",
                    legal_name=legal_name,
                    sector=industry,
                    sectoral_benchmark=sectoral_idx,
                    status="ACTIVE",
                    isin=isin,
                    exchange="XNSE",
                    ticker=sym,
                    listing_date=list_date,
                    source_provider="nse_archives",
                    source_record_id=f"XNSE:{sym}",
                    raw_payload_ref=f"{n50_ref}|{eq_ref}",
                    verified_at_utc=now_utc,
                )
            )
            meta_rows.append(
                MetadataIntervalSpec(
                    id=_uuid(f"meta:{eid}:{valid_from.isoformat()}"),
                    entity_id=eid,
                    legal_name=legal_name,
                    sector=industry,
                    industry=sectoral_idx,
                    listing_status="ACTIVE",
                    primary_exchange="XNSE",
                    currency="INR",
                    valid_from=valid_from,
                    valid_to=None,
                    source_provider="nse_archives",
                    source_record_id=f"XNSE:{sym}:meta",
                    source_published_at=valid_from,
                    source_timezone="Asia/Kolkata",
                    raw_payload_ref=eq_ref,
                )
            )
            id_rows.append(
                IdentifierIntervalSpec(
                    identifier_id=_uuid(f"ident:{eid}:XNSE:{sym}"),
                    entity_id=eid,
                    isin=isin,
                    ticker=sym,
                    exchange="XNSE",
                    valid_from=valid_from,
                    valid_to=None,
                    source_provider="nse_archives",
                    source_record_id=f"XNSE:{sym}:id",
                    raw_payload_ref=n50_ref,
                )
            )
            mem_rows.append(
                MembershipIntervalSpec(
                    id=_uuid(f"mem:{universe_name}:{eid}"),
                    universe_name=universe_name,
                    entity_id=eid,
                    market="IN",
                    membership_status="INCLUDED",
                    membership_basis="CURRENT_INDEX_CONSTITUENT",
                    reason=(
                        f"Live Nifty 50 constituent (sectoral index: {sectoral_idx}); "
                        "historical entry date unverified"
                    ),
                    valid_from=valid_from,
                    valid_to=None,
                    source_provider="nse_archives",
                    source_record_id=f"{universe_name}:XNSE:{sym}",
                    raw_payload_ref=n50_ref,
                )
            )

        sp_resp, _ = request_with_retry(client, "GET", SP500_WIKI_URL, retry_config=retry_cfg)
        sp_ref, _ = store.save_bytes("wikipedia", "sp500_constituents", sp_resp.content, ext="html")
        sp_df = pd.read_html(io.StringIO(sp_resp.text))[0]
        sp_by_sym = {str(row["Symbol"]).strip(): row for _, row in sp_df.iterrows()}

        sec_tickers_resp, _ = request_with_retry(
            client, "GET", SEC_TICKERS_URL, retry_config=retry_cfg, rate_limiter=limiter
        )
        sec_tickers_json = sec_tickers_resp.json()
        store.save_json("sec_edgar", "company_tickers", sec_tickers_json)
        sec_cik_map = {
            str(v.get("ticker") or "").strip().upper(): str(v["cik_str"]).zfill(10)
            for v in sec_tickers_json.values()
            if v.get("ticker") and v.get("cik_str") is not None
        }

        selected_us = [s for s in SP500_PRIORITY_SYMBOLS if s in sp_by_sym][:20]
        for sym in selected_us:
            sp_row = sp_by_sym[sym]
            wiki_cik = str(sp_row["CIK"]).zfill(10) if pd.notna(sp_row.get("CIK")) else None
            sec_sym = sym.replace(".", "-")
            cik10 = sec_cik_map.get(sec_sym) or wiki_cik
            assert cik10 is not None

            sub_resp, _ = request_with_retry(
                client,
                "GET",
                SEC_SUBMISSIONS_URL.format(cik10=cik10),
                retry_config=retry_cfg,
                rate_limiter=limiter,
            )
            sub = sub_resp.json()
            sub_ref, _ = store.save_json("sec_edgar", f"submissions_{cik10}", sub)

            legal_name = str(sub.get("name") or sp_row["Security"]).strip()
            gics_sector = str(sp_row.get("GICS Sector") or sub.get("sicDescription") or "Unknown").strip()
            spdr_etf = GICS_TO_SPDR_ETF.get(gics_sector, "SPY")
            exchanges = [str(e).strip() for e in (sub.get("exchanges") or []) if e]
            exchange = _sec_exchange_to_mic(exchanges[0] if exchanges else None, "XNYS")

            raw_added = str(sp_row.get("Date added") or "").strip()
            added_date: date | None = None
            try:
                if raw_added and raw_added != "nan":
                    added_date = date.fromisoformat(raw_added[:10])
            except ValueError:
                added_date = None

            name_ivs = _normalize_former_names(sub.get("formerNames") or [], legal_name, now_utc)
            earliest_sec = _earliest_sec_date(sub, name_ivs[0][1])
            id_start = min(name_ivs[0][1], earliest_sec)
            mem_start = (
                datetime(added_date.year, added_date.month, added_date.day, 14, 30, tzinfo=UTC)
                if added_date is not None
                else id_start
            )
            mem_basis: Any = (
                "HISTORICAL_INDEX_CONSTITUENT" if added_date is not None else "CURRENT_INDEX_CONSTITUENT"
            )
            eid = _uuid(f"entity:US:CIK{cik10}")
            ticker_to_eid[sym] = eid

            # SEC EDGAR and Wikipedia do not expose ISINs; report missing ISIN transparently
            missing_ids.append(
                MissingIdentifierEntry(
                    entity_id=eid,
                    ticker=sym,
                    market="US",
                    cohort="ACTIVE_US",
                    missing_fields=["isin"],
                    reason="SEC EDGAR submissions and Wikipedia S&P 500 table do not publish ISINs (not fabricated)",
                )
            )

            entities.append(
                EntityRecordSpec(
                    entity_id=eid,
                    cohort="ACTIVE_US",
                    primary_country="US",
                    legal_name=legal_name,
                    sector=gics_sector,
                    sectoral_benchmark=spdr_etf,
                    status="ACTIVE",
                    cik=cik10,
                    isin=None,
                    exchange=exchange,
                    ticker=sym,
                    listing_date=id_start.date(),
                    source_provider="sec_edgar",
                    source_record_id=f"CIK{cik10}",
                    raw_payload_ref=sub_ref,
                    verified_at_utc=now_utc,
                )
            )
            for nm, vf, vt in name_ivs:
                meta_rows.append(
                    MetadataIntervalSpec(
                        id=_uuid(f"meta:{eid}:{vf.isoformat()}"),
                        entity_id=eid,
                        legal_name=nm,
                        sector=gics_sector,
                        industry=str(sp_row.get("GICS Sub-Industry") or sub.get("sic") or ""),
                        listing_status="ACTIVE",
                        primary_exchange=exchange,
                        currency="USD",
                        valid_from=vf,
                        valid_to=vt,
                        source_provider="sec_edgar",
                        source_record_id=f"CIK{cik10}-meta-{vf.date().isoformat()}",
                        source_published_at=vf,
                        source_timezone="America/New_York",
                        raw_payload_ref=sub_ref,
                    )
                )
            id_rows.append(
                IdentifierIntervalSpec(
                    identifier_id=_uuid(f"ident:{eid}:{exchange}:{sym}"),
                    entity_id=eid,
                    isin=None,
                    ticker=sym,
                    cik=cik10,
                    exchange=exchange,
                    valid_from=id_start,
                    valid_to=None,
                    source_provider="sec_edgar",
                    source_record_id=f"CIK{cik10}-{sym}",
                    raw_payload_ref=sub_ref,
                )
            )
            mem_rows.append(
                MembershipIntervalSpec(
                    id=_uuid(f"mem:{universe_name}:{eid}"),
                    universe_name=universe_name,
                    entity_id=eid,
                    market="US",
                    membership_status="INCLUDED",
                    membership_basis=mem_basis,
                    reason=f"S&P 500 constituent (SPDR benchmark: {spdr_etf}, Date added: {added_date})",
                    valid_from=mem_start,
                    valid_to=None,
                    source_provider="wikipedia+sec_edgar",
                    source_record_id=f"{universe_name}:CIK{cik10}",
                    raw_payload_ref=f"{sp_ref}|{sub_ref}",
                )
            )

        fdic_resp, _ = request_with_retry(client, "GET", FDIC_FAILURES_URL, retry_config=retry_cfg)
        fdic_json = fdic_resp.json()
        fdic_ref, _ = store.save_json("fdic", "bank_failures", fdic_json)
        fdic_records = [item.get("data", {}) for item in fdic_json.get("data", [])]

        for d_spec in DISTRESSED_SPECS:
            if d_spec.market == "US":
                assert d_spec.cik is not None
                cik10 = d_spec.cik.zfill(10)
                sub_resp, _ = request_with_retry(
                    client,
                    "GET",
                    SEC_SUBMISSIONS_URL.format(cik10=cik10),
                    retry_config=retry_cfg,
                    rate_limiter=limiter,
                )
                sub = sub_resp.json()
                sub_ref, _ = store.save_json("sec_edgar", f"distressed_{cik10}", sub)

                legal_name = str(sub.get("name") or d_spec.ticker).strip()
                sector = str(sub.get("sicDescription") or "Financials").strip()
                name_ivs = _normalize_former_names(sub.get("formerNames") or [], legal_name, now_utc)
                earliest_sec = _earliest_sec_date(sub, name_ivs[0][1])
                id_start = min(name_ivs[0][1], earliest_sec)

                form25_dt = _extract_form25_dt(sub)
                effective_dt = form25_dt or d_spec.effective_at_utc
                fdic_match = next(
                    (
                        f
                        for f in fdic_records
                        if d_spec.fdic_name and d_spec.fdic_name in str(f.get("NAME", "")).upper()
                    ),
                    None,
                )
                eid = _uuid(f"entity:US:CIK{cik10}")
                ticker_to_eid[d_spec.ticker] = eid
                succ_eid = ticker_to_eid.get(d_spec.successor_ticker) if d_spec.successor_ticker else None

                missing_ids.append(
                    MissingIdentifierEntry(
                        entity_id=eid,
                        ticker=d_spec.ticker,
                        market="US",
                        cohort="DISTRESSED_DELISTED",
                        missing_fields=["isin"],
                        reason="SEC EDGAR submissions for delisted registrant do not publish ISIN",
                    )
                )

                entities.append(
                    EntityRecordSpec(
                        entity_id=eid,
                        cohort="DISTRESSED_DELISTED",
                        primary_country="US",
                        legal_name=legal_name,
                        sector=sector,
                        sectoral_benchmark=GICS_TO_SPDR_ETF.get(sector, "XLF"),
                        status=d_spec.final_status,
                        cik=cik10,
                        isin=None,
                        exchange=d_spec.exchange,
                        ticker=d_spec.ticker,
                        listing_date=id_start.date(),
                        source_provider="sec_edgar",
                        source_record_id=f"CIK{cik10}",
                        raw_payload_ref=sub_ref,
                        verified_at_utc=now_utc,
                    )
                )

                # Preserve historical legal names prior to effective delisting + final delisted state
                for idx, (nm, vf, vt) in enumerate(name_ivs):
                    is_last = idx == len(name_ivs) - 1
                    if is_last and vf < effective_dt:
                        meta_rows.append(
                            MetadataIntervalSpec(
                                id=_uuid(f"meta:{eid}:{vf.isoformat()}"),
                                entity_id=eid,
                                legal_name=nm,
                                sector=sector,
                                listing_status="ACTIVE",
                                primary_exchange=d_spec.exchange,
                                currency="USD",
                                valid_from=vf,
                                valid_to=effective_dt,
                                source_provider="sec_edgar",
                                source_record_id=f"CIK{cik10}-meta-act-{vf.date().isoformat()}",
                                source_published_at=vf,
                                source_timezone="America/New_York",
                                raw_payload_ref=sub_ref,
                            )
                        )
                        meta_rows.append(
                            MetadataIntervalSpec(
                                id=_uuid(f"meta:{eid}:{effective_dt.isoformat()}"),
                                entity_id=eid,
                                legal_name=nm,
                                sector=sector,
                                listing_status="ACQUIRED" if d_spec.final_status == "ACQUIRED" else "DELISTED",
                                delisted_reason=d_spec.distress_note,
                                primary_exchange=d_spec.exchange,
                                currency="USD",
                                valid_from=effective_dt,
                                valid_to=None,
                                source_provider="sec_edgar",
                                source_record_id=f"CIK{cik10}-meta-del",
                                source_published_at=effective_dt,
                                source_timezone="America/New_York",
                                raw_payload_ref=sub_ref,
                            )
                        )
                    else:
                        meta_rows.append(
                            MetadataIntervalSpec(
                                id=_uuid(f"meta:{eid}:{vf.isoformat()}"),
                                entity_id=eid,
                                legal_name=nm,
                                sector=sector,
                                listing_status="DELISTED" if is_last else "ACTIVE",
                                delisted_reason=d_spec.distress_note if is_last else None,
                                primary_exchange=d_spec.exchange,
                                currency="USD",
                                valid_from=vf,
                                valid_to=vt,
                                source_provider="sec_edgar",
                                source_record_id=f"CIK{cik10}-meta-{vf.date().isoformat()}",
                                source_published_at=vf,
                                source_timezone="America/New_York",
                                raw_payload_ref=sub_ref,
                            )
                        )

                id_rows.append(
                    IdentifierIntervalSpec(
                        identifier_id=_uuid(f"ident:{eid}:{d_spec.exchange}:{d_spec.ticker}"),
                        entity_id=eid,
                        isin=None,
                        ticker=d_spec.ticker,
                        cik=cik10,
                        exchange=d_spec.exchange,
                        valid_from=id_start,
                        valid_to=effective_dt,
                        source_provider="sec_edgar",
                        source_record_id=f"CIK{cik10}-{d_spec.ticker}",
                        raw_payload_ref=sub_ref,
                    )
                )
                mem_rows.append(
                    MembershipIntervalSpec(
                        id=_uuid(f"mem:{universe_name}:{eid}:inc"),
                        universe_name=universe_name,
                        entity_id=eid,
                        market="US",
                        membership_status="INCLUDED",
                        membership_basis="SELECTED_RESEARCH_SAMPLE",
                        reason=f"Pre-distress active window ({d_spec.distress_note})",
                        valid_from=id_start,
                        valid_to=effective_dt,
                        source_provider="sec_edgar",
                        source_record_id=f"{universe_name}:CIK{cik10}:inc",
                        raw_payload_ref=sub_ref,
                    )
                )
                mem_rows.append(
                    MembershipIntervalSpec(
                        id=_uuid(f"mem:{universe_name}:{eid}:del"),
                        universe_name=universe_name,
                        entity_id=eid,
                        market="US",
                        membership_status="DELISTED",
                        membership_basis="SELECTED_RESEARCH_SAMPLE",
                        reason=d_spec.distress_note,
                        valid_from=effective_dt,
                        valid_to=None,
                        source_provider="sec_edgar",
                        source_record_id=f"{universe_name}:CIK{cik10}:del",
                        raw_payload_ref=sub_ref,
                    )
                )
                ca_rows.append(
                    CorporateActionSpec(
                        action_id=_uuid(f"ca:{eid}:{d_spec.action_type}:{effective_dt.date().isoformat()}"),
                        entity_id=eid,
                        action_type=d_spec.action_type,
                        ex_date=effective_dt.date(),
                        announced_at=d_spec.announced_at_utc,
                        effective_at=effective_dt,
                        source_published_at=d_spec.announced_at_utc,
                        previous_entity_id=eid,
                        successor_entity_id=succ_eid,
                        adjustment_methodology="CORPORATE_RESTRUCTURING_EVENT",
                        source_provider="fdic+sec_edgar" if fdic_match else "sec_edgar",
                        source_record_id=f"CIK{cik10}-{d_spec.action_type}",
                        source_timezone="America/New_York",
                        raw_payload_ref=f"{sub_ref}|{fdic_ref}" if fdic_match else sub_ref,
                        metadata_json={
                            "note": d_spec.distress_note,
                            "fdic_cert": fdic_match.get("CERT") if fdic_match else None,
                            "fdic_fail_date": fdic_match.get("FAILDATE") if fdic_match else None,
                        },
                    )
                )
            else:
                assert d_spec.wiki_title is not None
                wiki_resp, _ = request_with_retry(
                    client, "GET", WIKI_SUMMARY_URL.format(title=d_spec.wiki_title), retry_config=retry_cfg
                )
                wiki_json = wiki_resp.json()
                wiki_ref, _ = store.save_json("wikipedia", f"summary_{d_spec.ticker}", wiki_json)

                eq_row = eq_rows.get(d_spec.ticker, {})
                yf_info: dict[str, Any] = {}
                if d_spec.yahoo_symbol:
                    try:
                        yf_sym = d_spec.yahoo_symbol

                        def _fetch_yf_info(sym: str = yf_sym) -> dict[str, Any]:
                            return dict(yf.Ticker(sym).info or {})

                        yf_info, _ = execute_with_retry(_fetch_yf_info, config=retry_cfg)
                    except Exception:
                        yf_info = {}
                raw_ref = wiki_ref
                if yf_info:
                    yf_ref, _ = store.save_json("yfinance", f"distressed_{d_spec.ticker}", yf_info)
                    raw_ref = f"{wiki_ref}|{yf_ref}"

                legal_name = (
                    eq_row.get("NAME OF COMPANY")
                    or yf_info.get("longName")
                    or str(wiki_json.get("title") or d_spec.ticker)
                ).strip()
                isin = (eq_row.get("ISIN NUMBER") or "").strip() or None
                fallback_sector = "Industrials" if d_spec.ticker == "JETAIRWAYS" else "Financial Services"
                sector = str(yf_info.get("sector") or fallback_sector)
                list_date = _parse_nse_listing_date(eq_row.get("DATE OF LISTING"))
                id_start = (
                    datetime(list_date.year, list_date.month, list_date.day, 3, 45, tzinfo=UTC)
                    if list_date is not None
                    else datetime(2005, 1, 1, 3, 45, tzinfo=UTC)
                )
                if id_start >= d_spec.effective_at_utc:
                    id_start = datetime(2005, 1, 1, 3, 45, tzinfo=UTC)

                eid = _uuid(f"entity:IN:XNSE:{d_spec.ticker}")
                ticker_to_eid[d_spec.ticker] = eid
                succ_eid = ticker_to_eid.get(d_spec.successor_ticker) if d_spec.successor_ticker else None

                missing_fields = []
                if isin is None:
                    missing_fields.append("isin")
                if list_date is None:
                    missing_fields.append("listing_date")
                if missing_fields:
                    missing_ids.append(
                        MissingIdentifierEntry(
                            entity_id=eid,
                            ticker=d_spec.ticker,
                            market="IN",
                            cohort="DISTRESSED_DELISTED",
                            missing_fields=missing_fields,
                            reason="Delisted from active NSE EQUITY_L.csv; missing ISIN/listing_date not fabricated",
                        )
                    )

                entities.append(
                    EntityRecordSpec(
                        entity_id=eid,
                        cohort="DISTRESSED_DELISTED",
                        primary_country="IN",
                        legal_name=legal_name,
                        sector=sector,
                        sectoral_benchmark=NSE_INDUSTRY_TO_NIFTY_INDEX.get(sector, "NIFTY 50"),
                        status=d_spec.final_status,
                        isin=isin,
                        exchange=d_spec.exchange,
                        ticker=d_spec.ticker,
                        listing_date=list_date,
                        source_provider="nse_archives+wikipedia" if eq_row else "wikipedia+yfinance",
                        source_record_id=f"XNSE:{d_spec.ticker}",
                        raw_payload_ref=raw_ref,
                        verified_at_utc=now_utc,
                    )
                )

                # Yes Bank remained listed through reconstruction; preserve pre- and post-reconstruction periods
                meta_rows.append(
                    MetadataIntervalSpec(
                        id=_uuid(f"meta:{eid}:{id_start.isoformat()}"),
                        entity_id=eid,
                        legal_name=legal_name,
                        sector=sector,
                        listing_status="ACTIVE",
                        primary_exchange=d_spec.exchange,
                        currency="INR",
                        valid_from=id_start,
                        valid_to=d_spec.effective_at_utc,
                        source_provider="nse_archives+wikipedia" if eq_row else "wikipedia",
                        source_record_id=f"XNSE:{d_spec.ticker}-pre",
                        source_published_at=id_start,
                        source_timezone="Asia/Kolkata",
                        raw_payload_ref=raw_ref,
                    )
                )
                if d_spec.remained_listed:
                    post_listing_status = "ACTIVE"
                elif d_spec.final_status in ("MERGED", "SUSPENDED"):
                    post_listing_status = d_spec.final_status
                else:
                    post_listing_status = "DELISTED"
                meta_rows.append(
                    MetadataIntervalSpec(
                        id=_uuid(f"meta:{eid}:{d_spec.effective_at_utc.isoformat()}"),
                        entity_id=eid,
                        legal_name=legal_name,
                        sector=sector,
                        listing_status=post_listing_status,
                        delisted_reason=None if d_spec.remained_listed else d_spec.distress_note,
                        primary_exchange=d_spec.exchange,
                        currency="INR",
                        valid_from=d_spec.effective_at_utc,
                        valid_to=None,
                        source_provider="nse_archives+wikipedia" if eq_row else "wikipedia",
                        source_record_id=f"XNSE:{d_spec.ticker}-post",
                        source_published_at=d_spec.effective_at_utc,
                        source_timezone="Asia/Kolkata",
                        raw_payload_ref=raw_ref,
                    )
                )

                id_rows.append(
                    IdentifierIntervalSpec(
                        identifier_id=_uuid(f"ident:{eid}:{d_spec.exchange}:{d_spec.ticker}"),
                        entity_id=eid,
                        isin=isin,
                        ticker=d_spec.ticker,
                        exchange=d_spec.exchange,
                        valid_from=id_start,
                        valid_to=None if d_spec.remained_listed else d_spec.effective_at_utc,
                        source_provider="nse_archives+wikipedia" if eq_row else "wikipedia",
                        source_record_id=f"XNSE:{d_spec.ticker}-id",
                        raw_payload_ref=raw_ref,
                    )
                )

                if d_spec.remained_listed:
                    mem_rows.append(
                        MembershipIntervalSpec(
                            id=_uuid(f"mem:{universe_name}:{eid}:pre"),
                            universe_name=universe_name,
                            entity_id=eid,
                            market="IN",
                            membership_status="INCLUDED",
                            membership_basis="SELECTED_RESEARCH_SAMPLE",
                            reason="Yes Bank historical pre-reconstruction period (remained listed)",
                            valid_from=id_start,
                            valid_to=d_spec.effective_at_utc,
                            source_provider="nse_archives+wikipedia",
                            source_record_id=f"{universe_name}:YESBANK:pre",
                            raw_payload_ref=raw_ref,
                        )
                    )
                    mem_rows.append(
                        MembershipIntervalSpec(
                            id=_uuid(f"mem:{universe_name}:{eid}:post"),
                            universe_name=universe_name,
                            entity_id=eid,
                            market="IN",
                            membership_status="INCLUDED",
                            membership_basis="SELECTED_RESEARCH_SAMPLE",
                            reason="Yes Bank post-reconstruction active listing (2020 Scheme)",
                            valid_from=d_spec.effective_at_utc,
                            valid_to=None,
                            source_provider="nse_archives+wikipedia",
                            source_record_id=f"{universe_name}:YESBANK:post",
                            raw_payload_ref=raw_ref,
                        )
                    )
                else:
                    mem_rows.append(
                        MembershipIntervalSpec(
                            id=_uuid(f"mem:{universe_name}:{eid}:inc"),
                            universe_name=universe_name,
                            entity_id=eid,
                            market="IN",
                            membership_status="INCLUDED",
                            membership_basis="SELECTED_RESEARCH_SAMPLE",
                            reason=f"Pre-delisting/merger window ({d_spec.distress_note})",
                            valid_from=id_start,
                            valid_to=d_spec.effective_at_utc,
                            source_provider="wikipedia",
                            source_record_id=f"{universe_name}:{d_spec.ticker}:inc",
                            raw_payload_ref=raw_ref,
                        )
                    )
                    mem_rows.append(
                        MembershipIntervalSpec(
                            id=_uuid(f"mem:{universe_name}:{eid}:del"),
                            universe_name=universe_name,
                            entity_id=eid,
                            market="IN",
                            membership_status="DELISTED",
                            membership_basis="SELECTED_RESEARCH_SAMPLE",
                            reason=d_spec.distress_note,
                            valid_from=d_spec.effective_at_utc,
                            valid_to=None,
                            source_provider="wikipedia",
                            source_record_id=f"{universe_name}:{d_spec.ticker}:del",
                            raw_payload_ref=raw_ref,
                        )
                    )

                ca_rows.append(
                    CorporateActionSpec(
                        action_id=_uuid(f"ca:{eid}:{d_spec.action_type}:{d_spec.effective_at_utc.date().isoformat()}"),
                        entity_id=eid,
                        action_type=d_spec.action_type,
                        ex_date=d_spec.effective_at_utc.date(),
                        announced_at=d_spec.announced_at_utc,
                        effective_at=d_spec.effective_at_utc,
                        source_published_at=d_spec.announced_at_utc,
                        previous_entity_id=eid,
                        successor_entity_id=succ_eid,
                        adjustment_methodology="CORPORATE_RESTRUCTURING_EVENT",
                        source_provider="wikipedia+nse_archives" if eq_row else "wikipedia",
                        source_record_id=f"XNSE:{d_spec.ticker}-{d_spec.action_type}",
                        source_timezone="Asia/Kolkata",
                        raw_payload_ref=raw_ref,
                        metadata_json={
                            "note": d_spec.distress_note,
                            "remained_listed": d_spec.remained_listed,
                            "wiki_extract": str(wiki_json.get("extract") or "")[:300],
                        },
                    )
                )

    return UniverseBundle(
        universe_name=universe_name,
        generated_at_utc=now_utc,
        entities=entities,
        metadata_history=meta_rows,
        identifiers=id_rows,
        memberships=mem_rows,
        corporate_actions=ca_rows,
        missing_identifiers=missing_ids,
    )
