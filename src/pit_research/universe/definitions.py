from datetime import date, datetime
from decimal import Decimal
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, Field

SANDBOX_48_UNIVERSE_NAME = "SANDBOX_48_V1"

SP500_PRIORITY_SYMBOLS: tuple[str, ...] = (
    "AAPL",
    "MSFT",
    "NVDA",
    "GOOGL",
    "META",
    "AMZN",
    "BRK.B",
    "JPM",
    "JNJ",
    "UNH",
    "XOM",
    "PG",
    "HD",
    "CAT",
    "LIN",
    "NEE",
    "AMT",
    "V",
    "LLY",
    "PEP",
)

NIFTY50_PRIORITY_SYMBOLS: tuple[str, ...] = (
    "HDFCBANK",
    "ICICIBANK",
    "SBIN",
    "AXISBANK",
    "KOTAKBANK",
    "BAJFINANCE",
    "RELIANCE",
    "ONGC",
    "TCS",
    "INFY",
    "HCLTECH",
    "BHARTIARTL",
    "ITC",
    "HINDUNILVR",
    "LT",
    "MARUTI",
    "M&M",
    "SUNPHARMA",
    "TITAN",
    "TATASTEEL",
)

GICS_TO_SPDR_ETF: dict[str, str] = {
    "Information Technology": "XLK",
    "Financials": "XLF",
    "Health Care": "XLV",
    "Consumer Discretionary": "XLY",
    "Consumer Staples": "XLP",
    "Energy": "XLE",
    "Industrials": "XLI",
    "Materials": "XLB",
    "Real Estate": "XLRE",
    "Utilities": "XLU",
    "Communication Services": "XLC",
}

NSE_INDUSTRY_TO_NIFTY_INDEX: dict[str, str] = {
    "Financial Services": "NIFTY FINANCIAL SERVICES",
    "Information Technology": "NIFTY IT",
    "Oil Gas & Consumable Fuels": "NIFTY OIL & GAS",
    "Fast Moving Consumer Goods": "NIFTY FMCG",
    "Automobile and Auto Components": "NIFTY AUTO",
    "Healthcare": "NIFTY PHARMA",
    "Metals & Mining": "NIFTY METAL",
    "Construction": "NIFTY INFRASTRUCTURE",
    "Construction Materials": "NIFTY INFRASTRUCTURE",
    "Capital Goods": "NIFTY INFRASTRUCTURE",
    "Power": "NIFTY ENERGY",
    "Telecommunication": "NIFTY INFRASTRUCTURE",
    "Consumer Durables": "NIFTY CONSUMER DURABLES",
    "Consumer Services": "NIFTY INDIA CONSUMPTION",
    "Services": "NIFTY SERVICES SECTOR",
}


class DistressedTargetSpec(BaseModel):
    key: str
    market: Literal["US", "IN"]
    exchange: str
    ticker: str
    cik: str | None = None
    isin: str | None = None
    bse_scrip: str | None = None
    wiki_title: str | None = None
    fdic_name: str | None = None
    yahoo_symbol: str | None = None
    successor_ticker: str | None = None
    action_type: str
    announced_at_utc: datetime
    effective_at_utc: datetime
    final_status: Literal["ACTIVE", "DELISTED", "MERGED", "ACQUIRED", "SUSPENDED", "RECONSTRUCTED"]
    remained_listed: bool = False
    distress_note: str


class EntityRecordSpec(BaseModel):
    entity_id: UUID
    cohort: Literal["ACTIVE_IN", "ACTIVE_US", "DISTRESSED_DELISTED"]
    entity_type: Literal["EQUITY", "ETF", "INDEX"] = "EQUITY"
    primary_country: Literal["US", "IN"]
    legal_name: str
    sector: str | None = None
    sectoral_benchmark: str | None = None
    status: str
    cik: str | None = None
    isin: str | None = None
    exchange: str
    ticker: str
    listing_date: date | None = None
    source_provider: str
    source_record_id: str
    raw_payload_ref: str
    verified_at_utc: datetime


class MetadataIntervalSpec(BaseModel):
    id: UUID
    entity_id: UUID
    legal_name: str
    sector: str | None = None
    industry: str | None = None
    listing_status: str
    delisted_reason: str | None = None
    primary_exchange: str
    currency: str
    valid_from: datetime
    valid_to: datetime | None = None
    source_provider: str
    source_record_id: str
    source_published_at: datetime
    source_timezone: str
    raw_payload_ref: str


class IdentifierIntervalSpec(BaseModel):
    identifier_id: UUID
    entity_id: UUID
    isin: str | None = None
    ticker: str | None = None
    cik: str | None = None
    exchange: str
    valid_from: datetime
    valid_to: datetime | None = None
    source_provider: str
    source_record_id: str
    raw_payload_ref: str


class MembershipIntervalSpec(BaseModel):
    id: UUID
    universe_name: str
    entity_id: UUID
    market: Literal["US", "IN"]
    membership_status: Literal["INCLUDED", "DELISTED", "EXCLUDED"]
    membership_basis: Literal[
        "CURRENT_INDEX_CONSTITUENT",
        "HISTORICAL_INDEX_CONSTITUENT",
        "SELECTED_RESEARCH_SAMPLE",
    ]
    reason: str
    valid_from: datetime
    valid_to: datetime | None = None
    source_provider: str
    source_record_id: str
    raw_payload_ref: str


class CorporateActionSpec(BaseModel):
    action_id: UUID
    entity_id: UUID
    action_type: str
    ex_date: date
    announced_at: datetime | None = None
    effective_at: datetime
    source_published_at: datetime
    split_ratio: Decimal | None = None
    previous_entity_id: UUID | None = None
    successor_entity_id: UUID | None = None
    adjustment_methodology: str
    source_provider: str
    source_record_id: str
    source_timezone: str
    raw_payload_ref: str
    metadata_json: dict[str, Any] = Field(default_factory=dict)


class MissingIdentifierEntry(BaseModel):
    entity_id: UUID
    ticker: str
    market: str
    cohort: str
    missing_fields: list[str]
    reason: str


class UniverseBundle(BaseModel):
    universe_name: str
    generated_at_utc: datetime
    entities: list[EntityRecordSpec]
    metadata_history: list[MetadataIntervalSpec]
    identifiers: list[IdentifierIntervalSpec]
    memberships: list[MembershipIntervalSpec]
    corporate_actions: list[CorporateActionSpec]
    missing_identifiers: list[MissingIdentifierEntry]


class UniverseValidationReport(BaseModel):
    universe_name: str
    total_entities: int
    active_in_count: int
    active_us_count: int
    distressed_delisted_count: int
    duplicate_entities: int
    overlapping_identifier_intervals: int
    overlapping_metadata_intervals: int
    us_sec_cik_coverage: str
    in_isin_coverage: str
    us_isin_coverage: str
    corporate_action_count: int
    passed: bool
    failures: list[str]
