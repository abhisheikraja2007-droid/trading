from collections.abc import Sequence
from datetime import datetime
from uuid import UUID, uuid5

from pydantic import BaseModel, ConfigDict
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.orm import Session

from pit_research.db.models import MacroFactor, MacroFactorSeries

MACRO_FACTOR_NAMESPACE = UUID("8b7d42c1-7d58-49a4-a7a1-60b44f72c310")


class MacroFactorSpec(BaseModel):
    model_config = ConfigDict(frozen=True)

    factor_code: str
    factor_name: str
    factor_category: str
    measurement_unit: str
    source_provider: str
    source_series_id: str
    source_timezone: str
    frequency: str
    market_calendar: str
    transformation_method: str
    publication_lag_days: int = 0
    is_active: bool = True

    @property
    def factor_id(self) -> UUID:
        return uuid5(MACRO_FACTOR_NAMESPACE, self.factor_code)

    @property
    def legacy_market(self) -> str:
        if self.market_calendar in ("XNSE", "XBOM") or "INDIA" in self.factor_code:
            return "IN"
        if self.factor_code in ("BRENT_CRUDE", "COPPER_HG", "USD_INR", "DXY_INDEX"):
            return "GLOBAL"
        return "US"

    @property
    def legacy_frequency(self) -> str:
        if self.frequency == "DAILY":
            return "DAILY"
        return "MONTHLY"


STEP2_MACRO_FACTOR_CATALOG: tuple[MacroFactorSpec, ...] = (
    MacroFactorSpec(
        factor_code="BRENT_CRUDE",
        factor_name="Brent Crude Oil Spot / Front Future",
        factor_category="COMMODITY",
        measurement_unit="USD_BBL",
        source_provider="yfinance",
        source_series_id="BZ=F",
        source_timezone="America/New_York",
        frequency="DAILY",
        market_calendar="XNYS",
        transformation_method="SIMPLE_RETURN",
        publication_lag_days=0,
    ),
    MacroFactorSpec(
        factor_code="BRENT_CRUDE_FRED",
        factor_name="Brent Crude Europe Spot (FRED DCOILBRENTEU)",
        factor_category="COMMODITY",
        measurement_unit="USD_BBL",
        source_provider="fred_public_csv",
        source_series_id="DCOILBRENTEU",
        source_timezone="America/Chicago",
        frequency="DAILY",
        market_calendar="XNYS",
        transformation_method="SIMPLE_RETURN",
        publication_lag_days=1,
    ),
    MacroFactorSpec(
        factor_code="COPPER_HG",
        factor_name="COMEX High-Grade Copper Futures",
        factor_category="COMMODITY",
        measurement_unit="USD_LB",
        source_provider="yfinance",
        source_series_id="HG=F",
        source_timezone="America/New_York",
        frequency="DAILY",
        market_calendar="XNYS",
        transformation_method="SIMPLE_RETURN",
        publication_lag_days=0,
    ),
    MacroFactorSpec(
        factor_code="USD_INR",
        factor_name="USD to INR Spot Exchange Rate",
        factor_category="CURRENCY",
        measurement_unit="FX_RATE",
        source_provider="yfinance",
        source_series_id="USDINR=X",
        source_timezone="UTC",
        frequency="DAILY",
        market_calendar="XNSE",
        transformation_method="SIMPLE_RETURN",
        publication_lag_days=0,
    ),
    MacroFactorSpec(
        factor_code="DXY_INDEX",
        factor_name="US Dollar Index (DXY)",
        factor_category="CURRENCY",
        measurement_unit="INDEX",
        source_provider="yfinance",
        source_series_id="DX-Y.NYB",
        source_timezone="America/New_York",
        frequency="DAILY",
        market_calendar="XNYS",
        transformation_method="SIMPLE_RETURN",
        publication_lag_days=0,
    ),
    MacroFactorSpec(
        factor_code="US_10Y_YIELD",
        factor_name="US 10-Year Treasury Constant Maturity Yield",
        factor_category="INTEREST_RATE",
        measurement_unit="PERCENT",
        source_provider="fred_public_csv",
        source_series_id="DGS10",
        source_timezone="America/New_York",
        frequency="DAILY",
        market_calendar="XNYS",
        transformation_method="FIRST_DIFF",
        publication_lag_days=1,
    ),
    MacroFactorSpec(
        factor_code="US_3M_TBILL",
        factor_name="US 13-Week Treasury Bill Yield",
        factor_category="INTEREST_RATE",
        measurement_unit="PERCENT",
        source_provider="yfinance",
        source_series_id="^IRX",
        source_timezone="America/New_York",
        frequency="DAILY",
        market_calendar="XNYS",
        transformation_method="FIRST_DIFF",
        publication_lag_days=0,
    ),
    MacroFactorSpec(
        factor_code="US_HY_SPREAD",
        factor_name="ICE BofA US High Yield OAS",
        factor_category="INTEREST_RATE",
        measurement_unit="PERCENT",
        source_provider="fred_public_csv",
        source_series_id="BAMLH0A0HYM2",
        source_timezone="America/Chicago",
        frequency="DAILY",
        market_calendar="XNYS",
        transformation_method="FIRST_DIFF",
        publication_lag_days=1,
    ),
    MacroFactorSpec(
        factor_code="US_FED_FUNDS",
        factor_name="Effective Federal Funds Rate",
        factor_category="POLICY",
        measurement_unit="PERCENT",
        source_provider="fred_public_csv",
        source_series_id="FEDFUNDS",
        source_timezone="America/New_York",
        frequency="MONTHLY",
        market_calendar="XNYS",
        transformation_method="FIRST_DIFF",
        publication_lag_days=3,
    ),
    MacroFactorSpec(
        factor_code="US_CPI_INDEX",
        factor_name="US CPI-U All Items (ALFRED Vintage-Aware)",
        factor_category="POLICY",
        measurement_unit="INDEX",
        source_provider="fred_alfred",
        source_series_id="CPIAUCSL",
        source_timezone="America/New_York",
        frequency="MONTHLY",
        market_calendar="XNYS",
        transformation_method="PCT_CHANGE",
        publication_lag_days=14,
    ),
    MacroFactorSpec(
        factor_code="INDIA_POLICY_RATE",
        factor_name="India Central Bank Policy / Interbank Rate",
        factor_category="POLICY",
        measurement_unit="PERCENT",
        source_provider="fred_public_csv",
        source_series_id="IRSTCI01INM156N",
        source_timezone="Asia/Kolkata",
        frequency="MONTHLY",
        market_calendar="XNSE",
        transformation_method="FIRST_DIFF",
        publication_lag_days=10,
    ),
    MacroFactorSpec(
        factor_code="INDIA_CPI_INDEX",
        factor_name="India Consumer Price Index All Items",
        factor_category="POLICY",
        measurement_unit="INDEX",
        source_provider="fred_public_csv",
        source_series_id="INDCPIALLMINMEI",
        source_timezone="Asia/Kolkata",
        frequency="MONTHLY",
        market_calendar="XNSE",
        transformation_method="PCT_CHANGE",
        publication_lag_days=15,
    ),
    MacroFactorSpec(
        factor_code="SP500_INDEX",
        factor_name="S&P 500 Composite Index",
        factor_category="MARKET_INDEX",
        measurement_unit="INDEX",
        source_provider="yfinance",
        source_series_id="^GSPC",
        source_timezone="America/New_York",
        frequency="DAILY",
        market_calendar="XNYS",
        transformation_method="SIMPLE_RETURN",
        publication_lag_days=0,
    ),
    MacroFactorSpec(
        factor_code="NIFTY50_INDEX",
        factor_name="Nifty 50 Equity Index",
        factor_category="MARKET_INDEX",
        measurement_unit="INDEX",
        source_provider="yfinance",
        source_series_id="^NSEI",
        source_timezone="Asia/Kolkata",
        frequency="DAILY",
        market_calendar="XNSE",
        transformation_method="SIMPLE_RETURN",
        publication_lag_days=0,
    ),
    MacroFactorSpec(
        factor_code="US_VIX",
        factor_name="CBOE Volatility Index (VIX)",
        factor_category="MARKET_INDEX",
        measurement_unit="INDEX",
        source_provider="yfinance",
        source_series_id="^VIX",
        source_timezone="America/New_York",
        frequency="DAILY",
        market_calendar="XNYS",
        transformation_method="FIRST_DIFF",
        publication_lag_days=0,
    ),
    MacroFactorSpec(
        factor_code="INDIA_VIX",
        factor_name="India VIX Index",
        factor_category="MARKET_INDEX",
        measurement_unit="INDEX",
        source_provider="yfinance",
        source_series_id="^INDIAVIX",
        source_timezone="Asia/Kolkata",
        frequency="DAILY",
        market_calendar="XNSE",
        transformation_method="FIRST_DIFF",
        publication_lag_days=0,
    ),
    MacroFactorSpec(
        factor_code="US_PHARMA_TARIFF_POLICY",
        factor_name="US Pharmaceutical Trade & Tariff Policy Indicator",
        factor_category="POLICY",
        measurement_unit="POLICY_EVENT",
        source_provider="us_treasury_sec",
        source_series_id="PHARMA_TARIFF",
        source_timezone="America/New_York",
        frequency="EVENT_DRIVEN",
        market_calendar="XNYS",
        transformation_method="LEVEL",
        publication_lag_days=0,
    ),
    MacroFactorSpec(
        factor_code="US_REVENUE_GEO_SHARE",
        factor_name="US Market Geographic Revenue Share Sensitivity",
        factor_category="REVENUE_GEOGRAPHY",
        measurement_unit="PCT",
        source_provider="sec_edgar",
        source_series_id="GEO_US_REV",
        source_timezone="America/New_York",
        frequency="QUARTERLY",
        market_calendar="XNYS",
        transformation_method="LEVEL",
        publication_lag_days=0,
    ),
)


def get_step2_macro_catalog(
    category: str | None = None,
) -> list[MacroFactorSpec]:
    if category is None:
        return list(STEP2_MACRO_FACTOR_CATALOG)
    return [f for f in STEP2_MACRO_FACTOR_CATALOG if f.factor_category == category]


def get_factor_spec(factor_code: str) -> MacroFactorSpec:
    for item in STEP2_MACRO_FACTOR_CATALOG:
        if item.factor_code == factor_code:
            return item
    raise KeyError(f"Unknown macro factor_code: {factor_code}")


def sync_macro_factor_registry(
    session: Session,
    factors: Sequence[MacroFactorSpec] | None = None,
    created_at_utc: datetime | None = None,
) -> int:
    catalog = list(factors or STEP2_MACRO_FACTOR_CATALOG)
    for spec in catalog:
        legacy_stmt = mysql_insert(MacroFactorSeries).values(
            factor_id=spec.factor_code,
            name=spec.factor_name[:128],
            market=spec.legacy_market,
            frequency=spec.legacy_frequency,
            units=spec.measurement_unit[:32],
            source_provider=spec.source_provider,
            source_ticker=spec.source_series_id,
            publication_lag_days=spec.publication_lag_days,
        )
        session.execute(
            legacy_stmt.on_duplicate_key_update(
                name=legacy_stmt.inserted.name,
                market=legacy_stmt.inserted.market,
                frequency=legacy_stmt.inserted.frequency,
                units=legacy_stmt.inserted.units,
                source_provider=legacy_stmt.inserted.source_provider,
                source_ticker=legacy_stmt.inserted.source_ticker,
                publication_lag_days=legacy_stmt.inserted.publication_lag_days,
            )
        )

        values: dict[str, object] = {
            "factor_id": spec.factor_id,
            "factor_code": spec.factor_code,
            "factor_name": spec.factor_name,
            "factor_category": spec.factor_category,
            "measurement_unit": spec.measurement_unit,
            "source_provider": spec.source_provider,
            "source_series_id": spec.source_series_id,
            "source_timezone": spec.source_timezone,
            "frequency": spec.frequency,
            "market_calendar": spec.market_calendar,
            "transformation_method": spec.transformation_method,
            "publication_lag_days": spec.publication_lag_days,
            "is_active": spec.is_active,
        }
        if created_at_utc is not None:
            values["created_at"] = created_at_utc
        mf_stmt = mysql_insert(MacroFactor).values(**values)
        session.execute(
            mf_stmt.on_duplicate_key_update(
                factor_name=mf_stmt.inserted.factor_name,
                factor_category=mf_stmt.inserted.factor_category,
                measurement_unit=mf_stmt.inserted.measurement_unit,
                source_provider=mf_stmt.inserted.source_provider,
                source_series_id=mf_stmt.inserted.source_series_id,
                source_timezone=mf_stmt.inserted.source_timezone,
                frequency=mf_stmt.inserted.frequency,
                market_calendar=mf_stmt.inserted.market_calendar,
                transformation_method=mf_stmt.inserted.transformation_method,
                publication_lag_days=mf_stmt.inserted.publication_lag_days,
                is_active=mf_stmt.inserted.is_active,
            )
        )
    session.flush()
    return len(catalog)
