from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid5

from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.orm import Session

from pit_research.db.models import (
    Entity,
    EntityMetadataHistory,
    SecurityIdentifier,
    UniverseMembership,
)
from pit_research.db.temporal import is_valid_at, validate_half_open_interval

SANDBOX_NAMESPACE = UUID("8b7d4c4a-9e3c-4f2d-8f5b-6b7c8d9e0f10")
SANDBOX_UNIVERSE_NAME = "SANDBOX_PIT_V1"
SEED_RETRIEVED_AT = datetime(2026, 12, 28, 18, 0, 0, tzinfo=UTC)


def deterministic_id(key: str) -> UUID:
    return uuid5(SANDBOX_NAMESPACE, key)


@dataclass(frozen=True, slots=True)
class EntitySeed:
    entity_id: UUID
    entity_type: str
    primary_country: str
    legal_name: str
    sector: str | None
    status: str
    cik: str | None
    isin: str | None
    cin: str | None
    source_provider: str
    source_record_id: str
    raw_payload_ref: str


@dataclass(frozen=True, slots=True)
class MetadataSeed:
    id: UUID
    entity_id: UUID
    legal_name: str
    sector: str | None
    industry: str | None
    listing_status: str
    delisted_reason: str | None
    primary_exchange: str
    currency: str
    valid_from: datetime
    valid_to: datetime | None
    source_provider: str
    source_record_id: str
    source_published_at: datetime
    source_timezone: str
    raw_payload_ref: str


@dataclass(frozen=True, slots=True)
class IdentifierSeed:
    identifier_id: UUID
    entity_id: UUID
    exchange: str
    id_type: str
    id_value: str
    ticker: str | None
    isin: str | None
    cik: str | None
    valid_from: datetime
    valid_to: datetime | None
    source_provider: str
    source_record_id: str
    raw_payload_ref: str


@dataclass(frozen=True, slots=True)
class MembershipSeed:
    id: UUID
    universe_name: str
    entity_id: UUID
    market: str
    membership_status: str
    reason: str
    valid_from: datetime
    valid_to: datetime | None
    source_provider: str
    source_record_id: str
    raw_payload_ref: str


@dataclass(frozen=True, slots=True)
class SandboxUniverseSpec:
    entities: list[EntitySeed]
    metadata_history: list[MetadataSeed]
    identifiers: list[IdentifierSeed]
    memberships: list[MembershipSeed]


def _utc(year: int, month: int, day: int, hour: int = 0, minute: int = 0) -> datetime:
    return datetime(year, month, day, hour, minute, tzinfo=UTC)


def build_sandbox_universe_spec(universe_name: str = SANDBOX_UNIVERSE_NAME) -> SandboxUniverseSpec:
    entities: list[EntitySeed] = []
    metadata_history: list[MetadataSeed] = []
    identifiers: list[IdentifierSeed] = []
    memberships: list[MembershipSeed] = []
    entity_lookup: dict[UUID, EntitySeed] = {}

    def add_entity(
        slug: str,
        entity_type: str,
        country: str,
        legal_name: str,
        sector: str | None = None,
        status: str = "ACTIVE",
        cik: str | None = None,
        isin: str | None = None,
        cin: str | None = None,
        provider: str = "sandbox_registry_v1",
    ) -> UUID:
        eid = deterministic_id(f"entity:{slug}")
        seed = EntitySeed(
            entity_id=eid,
            entity_type=entity_type,
            primary_country=country,
            legal_name=legal_name,
            sector=sector,
            status=status,
            cik=cik,
            isin=isin,
            cin=cin,
            source_provider=provider,
            source_record_id=slug,
            raw_payload_ref=f"seed://universe/{slug}",
        )
        entities.append(seed)
        entity_lookup[eid] = seed
        return eid

    def add_meta(
        slug: str,
        eid: UUID,
        legal_name: str,
        exchange: str,
        currency: str,
        valid_from: datetime,
        valid_to: datetime | None,
        status: str = "ACTIVE",
        sector: str | None = None,
        industry: str | None = None,
        delisted_reason: str | None = None,
        tz: str = "America/New_York",
    ) -> None:
        vf, vt = validate_half_open_interval(valid_from, valid_to)
        metadata_history.append(
            MetadataSeed(
                id=deterministic_id(f"meta:{slug}:{vf.isoformat()}"),
                entity_id=eid,
                legal_name=legal_name,
                sector=sector,
                industry=industry,
                listing_status=status,
                delisted_reason=delisted_reason,
                primary_exchange=exchange,
                currency=currency,
                valid_from=vf,
                valid_to=vt,
                source_provider="sandbox_registry_v1",
                source_record_id=f"{slug}-meta-{vf.date().isoformat()}",
                source_published_at=vf,
                source_timezone=tz,
                raw_payload_ref=f"seed://universe/{slug}/metadata",
            )
        )

    def add_ident(
        slug: str,
        eid: UUID,
        exchange: str,
        id_type: str,
        id_value: str,
        valid_from: datetime,
        valid_to: datetime | None,
    ) -> None:
        vf, vt = validate_half_open_interval(valid_from, valid_to)
        ent = entity_lookup[eid]
        identifiers.append(
            IdentifierSeed(
                identifier_id=deterministic_id(f"ident:{slug}:{exchange}:{id_type}:{id_value}:{vf.isoformat()}"),
                entity_id=eid,
                exchange=exchange,
                id_type=id_type,
                id_value=id_value,
                ticker=id_value,
                isin=ent.isin,
                cik=ent.cik,
                valid_from=vf,
                valid_to=vt,
                source_provider="sandbox_registry_v1",
                source_record_id=f"{slug}-{id_type}-{id_value}-{vf.date().isoformat()}",
                raw_payload_ref=f"seed://universe/{slug}/identifiers",
            )
        )

    def add_member(
        slug: str,
        eid: UUID,
        market: str,
        status: str,
        reason: str,
        valid_from: datetime,
        valid_to: datetime | None,
    ) -> None:
        vf, vt = validate_half_open_interval(valid_from, valid_to)
        memberships.append(
            MembershipSeed(
                id=deterministic_id(f"member:{universe_name}:{slug}:{vf.isoformat()}"),
                universe_name=universe_name,
                entity_id=eid,
                market=market,
                membership_status=status,
                reason=reason,
                valid_from=vf,
                valid_to=vt,
                source_provider="sandbox_registry_v1",
                source_record_id=f"{universe_name}-{slug}-{vf.date().isoformat()}",
                raw_payload_ref=f"seed://universe/{slug}/membership",
            )
        )

    spy = add_entity(
        "us_bench_spy", "ETF", "US", "SPDR S&P 500 ETF Trust", sector="Index", cik="0000884394", isin="US78462F1030"
    )
    add_meta(
        "us_bench_spy", spy, "SPDR S&P 500 ETF Trust", "XNYS", "USD", _utc(1993, 1, 22, 14, 30), None, sector="Index"
    )
    add_ident("us_bench_spy", spy, "XNYS", "TICKER", "SPY", _utc(1993, 1, 22, 14, 30), None)

    nifty = add_entity("in_bench_nifty50", "INDEX", "IN", "NIFTY 50 Index", sector="Index", isin=None)
    add_meta(
        "in_bench_nifty50",
        nifty,
        "NIFTY 50 Index",
        "XNSE",
        "INR",
        _utc(1996, 4, 22, 3, 45),
        None,
        sector="Index",
        tz="Asia/Kolkata",
    )
    add_ident("in_bench_nifty50", nifty, "XNSE", "NSE_SYMBOL", "^NSEI", _utc(1996, 4, 22, 3, 45), None)

    aapl = add_entity(
        "us_aapl", "EQUITY", "US", "Apple Inc.", sector="Technology", cik="0000320193", isin="US0378331005"
    )
    add_meta("us_aapl", aapl, "Apple Inc.", "XNAS", "USD", _utc(2007, 1, 9, 14, 30), None, sector="Technology")
    add_ident("us_aapl", aapl, "XNAS", "TICKER", "AAPL", _utc(1980, 12, 12, 14, 30), None)
    add_member("us_aapl", aapl, "US", "INCLUDED", "Large-cap US baseline", _utc(2015, 1, 1), None)

    msft = add_entity(
        "us_msft", "EQUITY", "US", "Microsoft Corporation", sector="Technology", cik="0000789019", isin="US5949181045"
    )
    add_meta(
        "us_msft", msft, "Microsoft Corporation", "XNAS", "USD", _utc(1986, 3, 13, 14, 30), None, sector="Technology"
    )
    add_ident("us_msft", msft, "XNAS", "TICKER", "MSFT", _utc(1986, 3, 13, 14, 30), None)
    add_member("us_msft", msft, "US", "INCLUDED", "Large-cap US baseline", _utc(2015, 1, 1), None)

    meta = add_entity(
        "us_meta",
        "EQUITY",
        "US",
        "Meta Platforms, Inc.",
        sector="Communication Services",
        cik="0001326801",
        isin="US30303M1027",
    )
    add_meta(
        "us_meta",
        meta,
        "Facebook, Inc.",
        "XNAS",
        "USD",
        _utc(2012, 5, 18, 13, 30),
        _utc(2021, 10, 28, 13, 30),
        sector="Communication Services",
    )
    add_meta(
        "us_meta",
        meta,
        "Meta Platforms, Inc.",
        "XNAS",
        "USD",
        _utc(2021, 10, 28, 13, 30),
        None,
        sector="Communication Services",
    )
    add_ident("us_meta", meta, "XNAS", "TICKER", "FB", _utc(2012, 5, 18, 13, 30), _utc(2022, 6, 9, 13, 30))
    add_ident("us_meta", meta, "XNAS", "TICKER", "META", _utc(2022, 6, 9, 13, 30), None)
    add_member("us_meta", meta, "US", "INCLUDED", "Large-cap US with historical rename", _utc(2015, 1, 1), None)

    twtr = add_entity(
        "us_twtr",
        "EQUITY",
        "US",
        "Twitter, Inc.",
        sector="Communication Services",
        status="DELISTED",
        cik="0001418091",
        isin="US90184L1026",
    )
    add_meta(
        "us_twtr",
        twtr,
        "Twitter, Inc.",
        "XNYS",
        "USD",
        _utc(2013, 11, 7, 14, 30),
        _utc(2022, 11, 8, 14, 30),
        status="ACTIVE",
        sector="Communication Services",
    )
    add_meta(
        "us_twtr",
        twtr,
        "Twitter, Inc.",
        "XNYS",
        "USD",
        _utc(2022, 11, 8, 14, 30),
        None,
        status="DELISTED",
        delisted_reason="Taken private / Form 25 delisting",
        sector="Communication Services",
    )
    add_ident("us_twtr", twtr, "XNYS", "TICKER", "TWTR", _utc(2013, 11, 7, 14, 30), _utc(2022, 11, 8, 14, 30))
    add_member("us_twtr", twtr, "US", "INCLUDED", "Active prior to buyout", _utc(2015, 1, 1), _utc(2022, 11, 8, 14, 30))
    add_member(
        "us_twtr",
        twtr,
        "US",
        "DELISTED",
        "Delisted after take-private acquisition",
        _utc(2022, 11, 8, 14, 30),
        None,
    )

    sivb = add_entity(
        "us_sivb",
        "EQUITY",
        "US",
        "SVB Financial Group",
        sector="Financials",
        status="DELISTED",
        cik="0000719739",
        isin="US78486Q1013",
    )
    add_meta(
        "us_sivb",
        sivb,
        "SVB Financial Group",
        "XNAS",
        "USD",
        _utc(1988, 1, 1, 14, 30),
        _utc(2023, 3, 28, 13, 30),
        status="ACTIVE",
        sector="Financials",
    )
    add_meta(
        "us_sivb",
        sivb,
        "SVB Financial Group",
        "XNAS",
        "USD",
        _utc(2023, 3, 28, 13, 30),
        None,
        status="DELISTED",
        delisted_reason="FDIC receivership and Chapter 11 bankruptcy",
        sector="Financials",
    )
    add_ident("us_sivb", sivb, "XNAS", "TICKER", "SIVB", _utc(1988, 1, 1, 14, 30), _utc(2023, 3, 28, 13, 30))
    add_member(
        "us_sivb",
        sivb,
        "US",
        "INCLUDED",
        "Survivorship-bias control (bank failure)",
        _utc(2015, 1, 1),
        _utc(2023, 3, 28, 13, 30),
    )
    add_member("us_sivb", sivb, "US", "DELISTED", "Delisted from Nasdaq", _utc(2023, 3, 28, 13, 30), None)

    reliance = add_entity(
        "in_reliance",
        "EQUITY",
        "IN",
        "Reliance Industries Limited",
        sector="Energy",
        isin="INE002A01018",
        cin="L17110MH1973PLC019786",
    )
    add_meta(
        "in_reliance",
        reliance,
        "Reliance Industries Limited",
        "XNSE",
        "INR",
        _utc(1995, 1, 1, 3, 45),
        None,
        sector="Energy",
        tz="Asia/Kolkata",
    )
    add_ident("in_reliance", reliance, "XNSE", "NSE_SYMBOL", "RELIANCE", _utc(1995, 1, 1, 3, 45), None)
    add_ident("in_reliance", reliance, "XBOM", "BSE_SCRIP", "500325", _utc(1995, 1, 1, 3, 45), None)
    add_member("in_reliance", reliance, "IN", "INCLUDED", "NIFTY 50 Indian baseline", _utc(2015, 1, 1), None)

    tcs = add_entity(
        "in_tcs",
        "EQUITY",
        "IN",
        "Tata Consultancy Services Limited",
        sector="Information Technology",
        isin="INE467B01029",
        cin="L22210MH1995PLC084781",
    )
    add_meta(
        "in_tcs",
        tcs,
        "Tata Consultancy Services Limited",
        "XNSE",
        "INR",
        _utc(2004, 8, 25, 3, 45),
        None,
        sector="Information Technology",
        tz="Asia/Kolkata",
    )
    add_ident("in_tcs", tcs, "XNSE", "NSE_SYMBOL", "TCS", _utc(2004, 8, 25, 3, 45), None)
    add_ident("in_tcs", tcs, "XBOM", "BSE_SCRIP", "532540", _utc(2004, 8, 25, 3, 45), None)
    add_member("in_tcs", tcs, "IN", "INCLUDED", "NIFTY 50 Indian baseline", _utc(2015, 1, 1), None)

    hdfcbank = add_entity(
        "in_hdfcbank",
        "EQUITY",
        "IN",
        "HDFC Bank Limited",
        sector="Financials",
        isin="INE040A01034",
        cin="L65920MH1994PLC080618",
    )
    add_meta(
        "in_hdfcbank",
        hdfcbank,
        "HDFC Bank Limited",
        "XNSE",
        "INR",
        _utc(1995, 5, 19, 3, 45),
        None,
        sector="Financials",
        tz="Asia/Kolkata",
    )
    add_ident("in_hdfcbank", hdfcbank, "XNSE", "NSE_SYMBOL", "HDFCBANK", _utc(1995, 5, 19, 3, 45), None)
    add_ident("in_hdfcbank", hdfcbank, "XBOM", "BSE_SCRIP", "500180", _utc(1995, 5, 19, 3, 45), None)
    add_member("in_hdfcbank", hdfcbank, "IN", "INCLUDED", "NIFTY 50 Indian baseline", _utc(2015, 1, 1), None)

    hdfc = add_entity(
        "in_hdfc",
        "EQUITY",
        "IN",
        "Housing Development Finance Corporation Limited",
        sector="Financials",
        status="MERGED",
        isin="INE001A01036",
        cin="L70100MH1977PLC019916",
    )
    add_meta(
        "in_hdfc",
        hdfc,
        "Housing Development Finance Corporation Limited",
        "XNSE",
        "INR",
        _utc(1995, 1, 1, 3, 45),
        _utc(2023, 7, 13, 3, 45),
        status="ACTIVE",
        sector="Financials",
        tz="Asia/Kolkata",
    )
    add_meta(
        "in_hdfc",
        hdfc,
        "Housing Development Finance Corporation Limited",
        "XNSE",
        "INR",
        _utc(2023, 7, 13, 3, 45),
        None,
        status="MERGED",
        delisted_reason="Amalgamated into HDFC Bank Limited",
        sector="Financials",
        tz="Asia/Kolkata",
    )
    add_ident("in_hdfc", hdfc, "XNSE", "NSE_SYMBOL", "HDFC", _utc(1995, 1, 1, 3, 45), _utc(2023, 7, 13, 3, 45))
    add_ident("in_hdfc", hdfc, "XBOM", "BSE_SCRIP", "500010", _utc(1995, 1, 1, 3, 45), _utc(2023, 7, 13, 3, 45))
    add_member(
        "in_hdfc",
        hdfc,
        "IN",
        "INCLUDED",
        "Active prior to HDFC Bank merger",
        _utc(2015, 1, 1),
        _utc(2023, 7, 13, 3, 45),
    )
    add_member("in_hdfc", hdfc, "IN", "DELISTED", "Merged into HDFC Bank Limited", _utc(2023, 7, 13, 3, 45), None)

    mindtree = add_entity(
        "in_mindtree",
        "EQUITY",
        "IN",
        "Mindtree Limited",
        sector="Information Technology",
        status="MERGED",
        isin="INE018I01017",
        cin="L72200KA1999PLC025564",
    )
    add_meta(
        "in_mindtree",
        mindtree,
        "Mindtree Limited",
        "XNSE",
        "INR",
        _utc(2007, 3, 7, 3, 45),
        _utc(2022, 11, 14, 3, 45),
        status="ACTIVE",
        sector="Information Technology",
        tz="Asia/Kolkata",
    )
    add_meta(
        "in_mindtree",
        mindtree,
        "Mindtree Limited",
        "XNSE",
        "INR",
        _utc(2022, 11, 14, 3, 45),
        None,
        status="MERGED",
        delisted_reason="Merged with L&T Infotech into LTIMindtree",
        sector="Information Technology",
        tz="Asia/Kolkata",
    )
    add_ident(
        "in_mindtree", mindtree, "XNSE", "NSE_SYMBOL", "MINDTREE", _utc(2007, 3, 7, 3, 45), _utc(2022, 11, 14, 3, 45)
    )
    add_member(
        "in_mindtree",
        mindtree,
        "IN",
        "INCLUDED",
        "Active prior to LTIMindtree merger",
        _utc(2015, 1, 1),
        _utc(2022, 11, 14, 3, 45),
    )
    add_member("in_mindtree", mindtree, "IN", "DELISTED", "Merged into LTIMindtree", _utc(2022, 11, 14, 3, 45), None)

    return SandboxUniverseSpec(
        entities=entities,
        metadata_history=metadata_history,
        identifiers=identifiers,
        memberships=memberships,
    )


def verify_spec_temporal_integrity(spec: SandboxUniverseSpec) -> None:
    def _assert_no_overlaps(intervals: list[tuple[datetime, datetime | None]], label: str) -> None:
        ordered = sorted(intervals, key=lambda pair: pair[0])
        for idx in range(len(ordered) - 1):
            _, cur_end = ordered[idx]
            next_start, _ = ordered[idx + 1]
            if cur_end is None or cur_end > next_start:
                raise ValueError(f"Overlapping intervals detected for {label}")

    meta_by_entity: dict[UUID, list[tuple[datetime, datetime | None]]] = {}
    for m in spec.metadata_history:
        meta_by_entity.setdefault(m.entity_id, []).append((m.valid_from, m.valid_to))
    for eid, ivs in meta_by_entity.items():
        _assert_no_overlaps(ivs, f"entity_metadata:{eid}")

    id_by_entity: dict[tuple[UUID, str], list[tuple[datetime, datetime | None]]] = {}
    id_by_symbol: dict[tuple[str, str], list[tuple[datetime, datetime | None]]] = {}
    for ident in spec.identifiers:
        id_by_entity.setdefault((ident.entity_id, ident.exchange), []).append((ident.valid_from, ident.valid_to))
        if ident.ticker is not None:
            id_by_symbol.setdefault((ident.exchange, ident.ticker), []).append((ident.valid_from, ident.valid_to))
    for eid_key, ivs in id_by_entity.items():
        _assert_no_overlaps(ivs, f"entity_ident:{eid_key}")
    for sym_key, ivs in id_by_symbol.items():
        _assert_no_overlaps(ivs, f"symbol_ident:{sym_key}")

    mem_by_entity: dict[tuple[str, UUID], list[tuple[datetime, datetime | None]]] = {}
    for mem in spec.memberships:
        mem_by_entity.setdefault((mem.universe_name, mem.entity_id), []).append((mem.valid_from, mem.valid_to))
    for mem_key, ivs in mem_by_entity.items():
        _assert_no_overlaps(ivs, f"universe_membership:{mem_key}")


def resolve_spec_symbol_as_of(
    spec: SandboxUniverseSpec,
    exchange: str,
    id_type: str,
    id_value: str,
    query_ts_utc: datetime,
) -> UUID | None:
    for ident in spec.identifiers:
        if (
            ident.exchange == exchange
            and ident.id_type == id_type
            and ident.id_value == id_value
            and is_valid_at(ident.valid_from, ident.valid_to, query_ts_utc)
        ):
            return ident.entity_id
    return None


def seed_sandbox_universe(
    session: Session,
    universe_name: str = SANDBOX_UNIVERSE_NAME,
    processing_version: str = "0.1.0",
) -> dict[str, int]:
    spec = build_sandbox_universe_spec(universe_name=universe_name)
    verify_spec_temporal_integrity(spec)

    entity_rows: list[dict[str, Any]] = [
        {
            "entity_id": e.entity_id,
            "entity_type": e.entity_type,
            "primary_country": e.primary_country,
            "legal_name": e.legal_name,
            "country": e.primary_country,
            "sector": e.sector,
            "status": e.status,
            "cik": e.cik,
            "isin": e.isin,
            "cin": e.cin,
            "created_at_utc": SEED_RETRIEVED_AT,
            "updated_at": SEED_RETRIEVED_AT,
            "source_provider": e.source_provider,
            "source_record_id": e.source_record_id,
            "retrieved_at_utc": SEED_RETRIEVED_AT,
            "raw_payload_ref": e.raw_payload_ref,
            "processing_version": processing_version,
        }
        for e in spec.entities
    ]
    ent_stmt = mysql_insert(Entity).values(entity_rows)
    session.execute(
        ent_stmt.on_duplicate_key_update(
            legal_name=ent_stmt.inserted.legal_name,
            country=ent_stmt.inserted.country,
            sector=ent_stmt.inserted.sector,
            status=ent_stmt.inserted.status,
            updated_at=ent_stmt.inserted.updated_at,
            isin=ent_stmt.inserted.isin,
            cin=ent_stmt.inserted.cin,
            cik=ent_stmt.inserted.cik,
            processing_version=ent_stmt.inserted.processing_version,
        )
    )

    meta_rows = [
        {
            "id": m.id,
            "entity_id": m.entity_id,
            "legal_name": m.legal_name,
            "sector": m.sector,
            "industry": m.industry,
            "listing_status": m.listing_status,
            "delisted_reason": m.delisted_reason,
            "primary_exchange": m.primary_exchange,
            "currency": m.currency,
            "valid_from": m.valid_from,
            "valid_to": m.valid_to,
            "source_provider": m.source_provider,
            "source_record_id": m.source_record_id,
            "source_published_at": m.source_published_at,
            "source_timezone": m.source_timezone,
            "retrieved_at_utc": SEED_RETRIEVED_AT,
            "raw_payload_ref": m.raw_payload_ref,
            "processing_version": processing_version,
            "data_quality_status": "VERIFIED",
        }
        for m in spec.metadata_history
    ]
    meta_stmt = mysql_insert(EntityMetadataHistory).values(meta_rows)
    session.execute(
        meta_stmt.on_duplicate_key_update(
            legal_name=meta_stmt.inserted.legal_name,
            listing_status=meta_stmt.inserted.listing_status,
            valid_to=meta_stmt.inserted.valid_to,
            processing_version=meta_stmt.inserted.processing_version,
        )
    )

    id_rows = [
        {
            "identifier_id": i.identifier_id,
            "entity_id": i.entity_id,
            "isin": i.isin,
            "ticker": i.ticker,
            "cik": i.cik,
            "exchange": i.exchange,
            "valid_from": i.valid_from,
            "valid_to": i.valid_to,
            "created_at": SEED_RETRIEVED_AT,
            "source_provider": i.source_provider,
            "source_record_id": i.source_record_id,
            "raw_payload_ref": i.raw_payload_ref,
            "processing_version": processing_version,
            "data_quality_status": "VERIFIED",
        }
        for i in spec.identifiers
    ]
    id_stmt = mysql_insert(SecurityIdentifier).values(id_rows)
    session.execute(
        id_stmt.on_duplicate_key_update(
            ticker=id_stmt.inserted.ticker,
            isin=id_stmt.inserted.isin,
            cik=id_stmt.inserted.cik,
            valid_to=id_stmt.inserted.valid_to,
            processing_version=id_stmt.inserted.processing_version,
        )
    )

    mem_rows = [
        {
            "id": mem.id,
            "universe_name": mem.universe_name,
            "entity_id": mem.entity_id,
            "market": mem.market,
            "membership_status": mem.membership_status,
            "reason": mem.reason,
            "valid_from": mem.valid_from,
            "valid_to": mem.valid_to,
            "source_provider": mem.source_provider,
            "source_record_id": mem.source_record_id,
            "retrieved_at_utc": SEED_RETRIEVED_AT,
            "raw_payload_ref": mem.raw_payload_ref,
            "processing_version": processing_version,
        }
        for mem in spec.memberships
    ]
    mem_stmt = mysql_insert(UniverseMembership).values(mem_rows)
    session.execute(
        mem_stmt.on_duplicate_key_update(
            membership_status=mem_stmt.inserted.membership_status,
            valid_to=mem_stmt.inserted.valid_to,
            processing_version=mem_stmt.inserted.processing_version,
        )
    )

    return {
        "entities": len(entity_rows),
        "metadata_intervals": len(meta_rows),
        "identifiers": len(id_rows),
        "memberships": len(mem_rows),
    }
