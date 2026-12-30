from datetime import UTC, date, datetime
from decimal import Decimal
from uuid import uuid4

import pytest
from sqlalchemy import and_, delete, func, select

from macro.factor_ingestion import (
    FREDGRAPH_CSV_URL,
    FredVintageIngestionAdapter,
    parse_fred_csv_observations,
    parse_us_treasury_csv,
    query_observations_as_of,
    select_latest_vintages,
    upsert_vintage_observations,
)
from macro.factor_registry import (
    STEP2_MACRO_FACTOR_CATALOG,
    get_factor_spec,
    get_step2_macro_catalog,
    sync_macro_factor_registry,
)
from pit_research.config import get_settings
from pit_research.db.engine import session_scope
from pit_research.db.models import MacroFactor, MacroFactorObservation, MacroFactorSeries
from pit_research.ingestion.base import RawPayloadStore


def test_macro_factor_catalog_covers_all_required_categories() -> None:
    all_specs = get_step2_macro_catalog()
    categories = {s.factor_category for s in all_specs}
    assert categories == {
        "COMMODITY",
        "CURRENCY",
        "INTEREST_RATE",
        "MARKET_INDEX",
        "POLICY",
        "REVENUE_GEOGRAPHY",
    }
    assert get_factor_spec("US_CPI_INDEX").source_provider == "fred_alfred"
    assert get_factor_spec("BRENT_CRUDE").source_provider == "yfinance"
    assert get_factor_spec("USD_INR").source_provider == "yfinance"
    assert len(all_specs) == len(STEP2_MACRO_FACTOR_CATALOG)


def test_parse_fred_csv_and_us_treasury_csv_preserve_tz_and_missing(tmp_path) -> None:
    cpi_spec = get_factor_spec("US_CPI_INDEX")
    fred_csv = "observation_date,CPIAUCSL\n2025-01-01,317.671\n2025-02-01,.\n2025-03-01,319.800\n"
    retrieved = datetime(2025, 4, 15, 12, 0, tzinfo=UTC)
    fred_rows = parse_fred_csv_observations(
        fred_csv,
        cpi_spec,
        start_date=date(2025, 1, 1),
        end_date=date(2025, 12, 31),
        raw_ref=str(tmp_path / "fred.csv"),
        payload_sha256="a" * 64,
        retrieved_at_utc=retrieved,
        vintage_date=date(2025, 4, 12),
        revision_number=1,
    )
    assert len(fred_rows) == 3
    assert fred_rows[0].observation_value == Decimal("317.671")
    assert fred_rows[1].is_missing is True
    assert fred_rows[1].observation_value is None
    assert fred_rows[2].return_1d is not None
    assert fred_rows[0].source_published_at_utc.tzinfo is UTC

    rates_spec = get_factor_spec("US_10Y_YIELD")
    treasury_csv = (
        'Date,"1 Mo","2 Mo","10 Yr","30 Yr"\n'
        "01/02/2025,4.35,4.33,4.57,4.79\n"
        "01/03/2025,4.31,4.30,4.60,4.82\n"
    )
    tr_rows = parse_us_treasury_csv(
        treasury_csv,
        rates_spec,
        start_date=date(2025, 1, 1),
        end_date=date(2025, 1, 31),
        raw_ref=str(tmp_path / "tr.csv"),
        payload_sha256="b" * 64,
        retrieved_at_utc=retrieved,
    )
    assert len(tr_rows) == 2
    assert tr_rows[0].observation_date == date(2025, 1, 2)
    assert tr_rows[0].observation_value == Decimal("4.57")
    assert tr_rows[1].return_1d is not None
    assert tr_rows[1].source_provider == "us_treasury"


def test_alfred_multi_vintage_parsing_tracks_revisions_via_mock_transport(tmp_path) -> None:
    import httpx

    v1_csv = "observation_date,CPIAUCSL\n2025-01-01,317.000\n2025-02-01,318.000\n"
    v2_csv = "observation_date,CPIAUCSL\n2025-01-01,317.250\n2025-02-01,318.000\n"

    def _handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "vintage_date=2025-02-15" in url:
            return httpx.Response(200, text=v1_csv)
        if "vintage_date=2025-03-15" in url:
            return httpx.Response(200, text=v2_csv)
        if url.startswith(FREDGRAPH_CSV_URL):
            return httpx.Response(200, text=v2_csv)
        return httpx.Response(404, text="not found")

    client = httpx.Client(transport=httpx.MockTransport(_handler))
    adapter = FredVintageIngestionAdapter(payload_store=RawPayloadStore(tmp_path), http_client=client)
    spec = get_factor_spec("US_CPI_INDEX")
    rows, issues = adapter.fetch_series(
        spec,
        start_date=date(2025, 1, 1),
        end_date=date(2025, 2, 28),
        vintage_dates=[date(2025, 2, 15), date(2025, 3, 15)],
    )
    assert issues == []
    jan_rows = [r for r in rows if r.observation_date == date(2025, 1, 1)]
    assert len(jan_rows) == 2
    assert jan_rows[0].revision_number == 1
    assert jan_rows[0].observation_value == Decimal("317.000")
    assert jan_rows[1].revision_number == 2
    assert jan_rows[1].observation_value == Decimal("317.250")
    assert jan_rows[1].data_quality_status == "REVISED"


def test_select_latest_vintages_prevents_future_revision_leakage() -> None:
    obs_date = date(2025, 1, 1)
    r1 = MacroFactorObservation(
        obs_id=uuid4(),
        observation_id=uuid4(),
        factor_id="US_CPI_INDEX",
        factor_code="US_CPI_INDEX",
        observation_date=obs_date,
        value=Decimal("317.000"),
        observation_value=Decimal("317.000"),
        source_published_at=datetime(2025, 2, 15, 13, 30, tzinfo=UTC),
        source_timezone="America/New_York",
        published_at_utc=datetime(2025, 2, 15, 18, 30, tzinfo=UTC),
        source_published_at_utc=datetime(2025, 2, 15, 18, 30, tzinfo=UTC),
        retrieved_at_utc=datetime(2025, 2, 16, 0, 0, tzinfo=UTC),
        source_record_id="US_CPI_INDEX:2025-01-01:r1",
        revision_number=1,
        source_provider="fred_alfred",
        data_quality_status="VERIFIED",
        raw_payload_reference="ref1",
        payload_sha256="1" * 64,
        is_missing=False,
        processing_version="v1",
    )
    r2 = MacroFactorObservation(
        obs_id=uuid4(),
        observation_id=uuid4(),
        factor_id="US_CPI_INDEX",
        factor_code="US_CPI_INDEX",
        observation_date=obs_date,
        value=Decimal("317.500"),
        observation_value=Decimal("317.500"),
        source_published_at=datetime(2025, 3, 15, 13, 30, tzinfo=UTC),
        source_timezone="America/New_York",
        published_at_utc=datetime(2025, 3, 15, 17, 30, tzinfo=UTC),
        source_published_at_utc=datetime(2025, 3, 15, 17, 30, tzinfo=UTC),
        retrieved_at_utc=datetime(2025, 3, 16, 0, 0, tzinfo=UTC),
        source_record_id="US_CPI_INDEX:2025-01-01:r2",
        revision_number=2,
        source_provider="fred_alfred",
        data_quality_status="REVISED",
        raw_payload_reference="ref2",
        payload_sha256="2" * 64,
        is_missing=False,
        processing_version="v1",
    )

    at_feb20 = select_latest_vintages([r1, r2], datetime(2025, 2, 20, 0, 0, tzinfo=UTC))
    assert len(at_feb20) == 1
    assert at_feb20[0].revision_number == 1
    assert at_feb20[0].observation_value == Decimal("317.000")

    at_mar20 = select_latest_vintages([r1, r2], datetime(2025, 3, 20, 0, 0, tzinfo=UTC))
    assert len(at_mar20) == 1
    assert at_mar20[0].revision_number == 2
    assert at_mar20[0].observation_value == Decimal("317.500")


@pytest.mark.integration
def test_mariadb_idempotent_factor_registry_and_vintage_ingestion(tmp_path) -> None:
    test_url = get_settings().test_database_url
    spec = get_factor_spec("US_CPI_INDEX")
    obs_rows = parse_fred_csv_observations(
        "observation_date,CPIAUCSL\n1999-01-01,164.300\n",
        spec,
        start_date=date(1999, 1, 1),
        end_date=date(1999, 1, 31),
        raw_ref=str(tmp_path / "v1.csv"),
        payload_sha256="c" * 64,
        retrieved_at_utc=datetime(2026, 1, 1, 0, 0, tzinfo=UTC),
        vintage_date=date(1999, 2, 15),
        revision_number=1,
    )
    obs_rev2 = parse_fred_csv_observations(
        "observation_date,CPIAUCSL\n1999-01-01,164.600\n",
        spec,
        start_date=date(1999, 1, 1),
        end_date=date(1999, 1, 31),
        raw_ref=str(tmp_path / "v2.csv"),
        payload_sha256="d" * 64,
        retrieved_at_utc=datetime(2026, 1, 1, 0, 0, tzinfo=UTC),
        vintage_date=date(1999, 3, 15),
        revision_number=2,
    )

    try:
        with session_scope(test_url) as session:
            n1 = sync_macro_factor_registry(session)
            n2 = sync_macro_factor_registry(session)
            assert n1 == n2 == len(STEP2_MACRO_FACTOR_CATALOG)

            factor_count = session.execute(select(func.count(MacroFactor.factor_id))).scalar_one()
            series_count = session.execute(select(func.count(MacroFactorSeries.factor_id))).scalar_one()
            assert factor_count >= len(STEP2_MACRO_FACTOR_CATALOG)
            assert series_count >= len(STEP2_MACRO_FACTOR_CATALOG)

            upsert_vintage_observations(session, obs_rows + obs_rev2)
            cnt_after_first = session.execute(
                select(func.count(MacroFactorObservation.obs_id)).where(
                    and_(
                        MacroFactorObservation.factor_code == "US_CPI_INDEX",
                        MacroFactorObservation.observation_date == date(1999, 1, 1),
                    )
                )
            ).scalar_one()
            upsert_vintage_observations(session, obs_rows + obs_rev2)
            cnt_after_second = session.execute(
                select(func.count(MacroFactorObservation.obs_id)).where(
                    and_(
                        MacroFactorObservation.factor_code == "US_CPI_INDEX",
                        MacroFactorObservation.observation_date == date(1999, 1, 1),
                    )
                )
            ).scalar_one()
            assert cnt_after_first == 2
            assert cnt_after_second == 2

            as_of_feb = query_observations_as_of(
                session, "US_CPI_INDEX", datetime(1999, 2, 20, 0, 0, tzinfo=UTC)
            )
            assert len(as_of_feb) == 1
            assert as_of_feb[0].revision_number == 1
            assert as_of_feb[0].observation_value == Decimal("164.300")

            as_of_mar = query_observations_as_of(
                session, "US_CPI_INDEX", datetime(1999, 3, 20, 0, 0, tzinfo=UTC)
            )
            assert len(as_of_mar) == 1
            assert as_of_mar[0].revision_number == 2
            assert as_of_mar[0].observation_value == Decimal("164.600")
    finally:
        with session_scope(test_url) as session:
            session.execute(
                delete(MacroFactorObservation).where(
                    and_(
                        MacroFactorObservation.factor_code == "US_CPI_INDEX",
                        MacroFactorObservation.observation_date == date(1999, 1, 1),
                    )
                )
            )
