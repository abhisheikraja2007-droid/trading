import math
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import httpx
import pandas as pd
import pytest
from scipy.stats import t as student_t

from pit_research.db.temporal import OPEN_ENDED_VALID_TO
from pit_research.ingestion.base import RawPayloadStore
from pit_research.ingestion.retry import ConfigurableRateLimiter, RetryConfig
from pit_research.macro import (
    FredPublicCsvAdapter,
    RollingMacroExposureEngine,
    YahooMacroAdapter,
    build_exposure_intervals,
    compute_rolling_ols_exposure,
    get_default_macro_factors,
)
from pit_research.phase2.contracts import MacroFactorDefinition


def test_default_macro_factors_catalog() -> None:
    factors = get_default_macro_factors()
    by_id = {f.factor_id: f for f in factors}
    expected_specs = {
        "US_10Y_YIELD": ("yfinance", "^TNX", "US", "DAILY", "PERCENT", 0),
        "US_3M_TBILL": ("yfinance", "^IRX", "US", "DAILY", "PERCENT", 0),
        "US_VIX": ("yfinance", "^VIX", "US", "DAILY", "INDEX", 0),
        "SP500_INDEX": ("yfinance", "^GSPC", "US", "DAILY", "INDEX", 0),
        "USD_INR": ("yfinance", "USDINR=X", "GLOBAL", "DAILY", "FX_RATE", 0),
        "DXY_INDEX": ("yfinance", "DX-Y.NYB", "GLOBAL", "DAILY", "INDEX", 0),
        "BRENT_CRUDE": ("yfinance", "BZ=F", "GLOBAL", "DAILY", "USD_BBL", 0),
        "NIFTY50_INDEX": ("yfinance", "^NSEI", "IN", "DAILY", "INDEX", 0),
        "INDIA_VIX": ("yfinance", "^INDIAVIX", "IN", "DAILY", "INDEX", 0),
        "US_HY_SPREAD": ("fred_public_csv", "BAMLH0A0HYM2", "US", "DAILY", "PERCENT", 1),
        "US_CPI_INDEX": ("fred_public_csv", "CPIAUCSL", "US", "MONTHLY", "INDEX", 14),
    }
    assert set(by_id.keys()) == set(expected_specs.keys())
    for fid, (provider, ticker, market, freq, units, lag) in expected_specs.items():
        spec = by_id[fid]
        assert spec.source_provider == provider
        assert spec.source_ticker == ticker
        assert spec.market == market
        assert spec.frequency == freq
        assert spec.units == units
        assert spec.publication_lag_days == lag


def test_hand_calculated_ols_exposure_exact() -> None:
    x_cycle = [-0.02, -0.01, 0.0, 0.01, 0.02]
    e_cycle = [0.001, -0.002, 0.0, 0.002, -0.001]
    factor_returns = x_cycle * 4
    stock_returns = [0.001 + 1.5 * x + e for x, e in zip(factor_returns, e_cycle * 4, strict=True)]

    corr, beta, beta_se, t_stat, p_value, r_squared, is_sig, status = compute_rolling_ols_exposure(
        stock_returns,
        factor_returns,
        min_obs=20,
    )

    expected_beta = 1.5
    expected_se = 0.1 / math.sqrt(18.0)
    expected_t = expected_beta / expected_se
    expected_p = float(2.0 * student_t.sf(abs(expected_t), df=18))
    expected_r2 = 225.0 / 226.0
    expected_corr = math.sqrt(expected_r2)

    assert status == "COMPUTED"
    assert corr is not None and math.isclose(corr, expected_corr, rel_tol=1e-12, abs_tol=1e-12)
    assert beta is not None and math.isclose(beta, expected_beta, rel_tol=1e-12, abs_tol=1e-12)
    assert beta_se is not None and math.isclose(beta_se, expected_se, rel_tol=1e-12, abs_tol=1e-12)
    assert t_stat is not None and math.isclose(t_stat, expected_t, rel_tol=1e-12, abs_tol=1e-12)
    assert p_value is not None and math.isclose(p_value, expected_p, rel_tol=1e-12, abs_tol=1e-12)
    assert r_squared is not None and math.isclose(r_squared, expected_r2, rel_tol=1e-12, abs_tol=1e-12)
    assert is_sig is True


def test_ols_insufficient_history_and_length_mismatch() -> None:
    corr, beta, beta_se, t_stat, p_value, r_squared, is_sig, status = compute_rolling_ols_exposure(
        [0.01] * 10,
        [0.02, -0.01] * 5,
        min_obs=20,
    )
    assert status == "INSUFFICIENT_HISTORY"
    assert corr is None
    assert beta is None
    assert beta_se is None
    assert t_stat is None
    assert p_value is None
    assert r_squared is None
    assert is_sig is None

    with pytest.raises(ValueError, match="identical length"):
        compute_rolling_ols_exposure([0.01, 0.02], [0.01], min_obs=2)


def test_lookahead_blocking_excludes_future_published_observations(tmp_path: Path) -> None:
    engine = RollingMacroExposureEngine(raw_payload_dir=tmp_path)
    entity_id = uuid4()

    trading_days = [date(2025, 1, 2) + timedelta(days=i) for i in range(30)]
    equity_returns = [
        (
            d,
            datetime(d.year, d.month, d.day, 21, 0, tzinfo=UTC),
            0.001 + 2.0 * (0.01 if i % 2 == 0 else -0.01),
            "SPLIT_AND_DIVIDEND_TOTAL_RETURN",
        )
        for i, d in enumerate(trading_days)
    ]

    snapshot_date = trading_days[24]
    snapshot_utc = datetime(snapshot_date.year, snapshot_date.month, snapshot_date.day, 21, 0, tzinfo=UTC)

    macro_obs = []
    for i, d in enumerate(trading_days):
        ret_val = 0.01 if i % 2 == 0 else -0.01
        pub_utc = (
            snapshot_utc + timedelta(days=1)
            if i >= 15
            else datetime(d.year, d.month, d.day, 21, 0, tzinfo=UTC)
        )
        macro_obs.append((d, pub_utc, ret_val, False))

    records = engine.compute_exposures_from_series(
        entity_id=entity_id,
        exchange="XNYS",
        factor_id="US_HY_SPREAD",
        factor_provider="fred_public_csv",
        window_sessions=60,
        snapshots=[(snapshot_date, snapshot_utc)],
        equity_returns=equity_returns,
        factor_observations=macro_obs,
        min_obs=20,
    )

    assert len(records) == 1
    rec = records[0]
    assert rec.sample_size == 15
    assert rec.exposure_status == "INSUFFICIENT_HISTORY"
    assert rec.rolling_beta is None
    assert rec.valid_from == snapshot_utc
    assert rec.valid_to == OPEN_ENDED_VALID_TO

    macro_obs_all_available = [
        (
            d,
            datetime(d.year, d.month, d.day, 21, 0, tzinfo=UTC),
            0.01 if i % 2 == 0 else -0.01,
            False,
        )
        for i, d in enumerate(trading_days)
    ]
    computed_records = engine.compute_exposures_from_series(
        entity_id=entity_id,
        exchange="XNYS",
        factor_id="SP500_INDEX",
        factor_provider="yfinance",
        window_sessions=60,
        snapshots=[(snapshot_date, snapshot_utc)],
        equity_returns=equity_returns,
        factor_observations=macro_obs_all_available,
        min_obs=20,
    )
    assert len(computed_records) == 1
    assert computed_records[0].sample_size == 25
    assert computed_records[0].exposure_status == "COMPUTED"
    assert computed_records[0].rolling_beta is not None
    assert math.isclose(computed_records[0].rolling_beta, 2.0, rel_tol=1e-9, abs_tol=1e-9)


def test_missing_factor_data_status(tmp_path: Path) -> None:
    engine = RollingMacroExposureEngine(raw_payload_dir=tmp_path)
    entity_id = uuid4()
    snap_date = date(2025, 2, 10)
    snap_utc = datetime(2025, 2, 10, 21, 0, tzinfo=UTC)
    equity_returns = [
        (
            date(2025, 2, d),
            datetime(2025, 2, d, 21, 0, tzinfo=UTC),
            0.005,
            "RAW_UNADJUSTED",
        )
        for d in range(1, 11)
    ]
    future_only_obs = [
        (date(2025, 2, 5), snap_utc + timedelta(hours=12), 0.01, False),
    ]
    records = engine.compute_exposures_from_series(
        entity_id=entity_id,
        exchange="XNYS",
        factor_id="US_HY_SPREAD",
        factor_provider="fred_public_csv",
        window_sessions=60,
        snapshots=[(snap_date, snap_utc)],
        equity_returns=equity_returns,
        factor_observations=future_only_obs,
        min_obs=20,
    )
    assert len(records) == 1
    assert records[0].exposure_status == "MISSING_FACTOR_DATA"
    assert records[0].sample_size == 0
    assert records[0].rolling_beta is None


def test_non_overlapping_contiguous_intervals_end_in_open_ended_valid_to(tmp_path: Path) -> None:
    t1 = datetime(2025, 1, 31, 21, 0, tzinfo=UTC)
    t2 = datetime(2025, 2, 28, 21, 0, tzinfo=UTC)
    t3 = datetime(2025, 3, 31, 20, 0, tzinfo=UTC)

    intervals = build_exposure_intervals(
        [
            (date(2025, 3, 31), t3),
            (date(2025, 1, 31), t1),
            (date(2025, 2, 28), t2),
        ]
    )
    assert len(intervals) == 3
    assert intervals[0][2] == t1 and intervals[0][3] == t2
    assert intervals[1][2] == t2 and intervals[1][3] == t3
    assert intervals[2][2] == t3 and intervals[2][3] == OPEN_ENDED_VALID_TO

    for i in range(len(intervals) - 1):
        assert intervals[i][3] == intervals[i + 1][2]
        assert intervals[i][2] < intervals[i][3]

    engine = RollingMacroExposureEngine(raw_payload_dir=tmp_path)
    records = engine.compute_exposures_from_series(
        entity_id=uuid4(),
        exchange="XNYS",
        factor_id="US_VIX",
        factor_provider="yfinance",
        window_sessions=60,
        snapshots=[(date(2025, 1, 31), t1), (date(2025, 2, 28), t2), (date(2025, 3, 31), t3)],
        equity_returns=[],
        factor_observations=[],
    )
    assert [r.valid_from for r in records] == [t1, t2, t3]
    assert [r.valid_to for r in records] == [t2, t3, OPEN_ENDED_VALID_TO]


def test_fred_public_csv_adapter_lag_and_error_handling(tmp_path: Path) -> None:
    csv_body = (
        "observation_date,BAMLH0A0HYM2\n"
        "2025-01-01,.\n"
        "2025-01-02,3.00\n"
        "2025-01-03,3.25\n"
    )

    def handler(request: httpx.Request) -> httpx.Response:
        if "BAMLH0A0HYM2" in str(request.url):
            return httpx.Response(200, text=csv_body)
        return httpx.Response(404, text="Not Found")

    client = httpx.Client(transport=httpx.MockTransport(handler))
    store = RawPayloadStore(tmp_path)
    adapter = FredPublicCsvAdapter(
        payload_store=store,
        retry_config=RetryConfig(max_attempts=1, base_delay_seconds=0.01, max_delay_seconds=0.01),
        rate_limiter=ConfigurableRateLimiter(requests_per_second=100.0, burst_capacity=10),
        fred_api_key="",
        http_client=client,
    )

    hy_factor = next(f for f in get_default_macro_factors() if f.factor_id == "US_HY_SPREAD")
    obs, issues = adapter.fetch_series(hy_factor, date(2025, 1, 1), date(2025, 1, 5))
    assert issues == []
    assert len(obs) == 3
    assert obs[0].is_missing is True
    assert obs[0].value is None
    assert obs[0].return_1d is None
    assert obs[1].value == Decimal("3.00000000")
    assert obs[1].return_1d is None
    assert obs[2].value == Decimal("3.25000000")
    assert obs[2].return_1d is not None and math.isclose(obs[2].return_1d, 0.0025, abs_tol=1e-12)

    for item in obs:
        obs_midnight = datetime(
            item.observation_date.year,
            item.observation_date.month,
            item.observation_date.day,
            tzinfo=UTC,
        )
        assert item.published_at_utc > obs_midnight
        assert item.published_at_utc.date() >= item.observation_date + timedelta(days=1)
        assert len(item.payload_sha256) == 64
        assert Path(item.raw_payload_reference).exists()

    missing_factor = MacroFactorDefinition(
        factor_id="BAD_SERIES",
        name="Missing",
        market="US",
        frequency="DAILY",
        units="INDEX",
        source_provider="fred_public_csv",
        source_ticker="DOES_NOT_EXIST",
        publication_lag_days=1,
    )
    bad_obs, bad_issues = adapter.fetch_series(missing_factor, date(2025, 1, 1), date(2025, 1, 5))
    assert bad_obs == []
    assert len(bad_issues) == 1
    client.close()


def test_fred_monthly_cpi_publication_lag(tmp_path: Path) -> None:
    cpi_csv = "DATE,CPIAUCSL\n2025-01-01,317.671\n2025-02-01,319.082\n"
    client = httpx.Client(transport=httpx.MockTransport(lambda req: httpx.Response(200, text=cpi_csv)))
    adapter = FredPublicCsvAdapter(
        payload_store=RawPayloadStore(tmp_path),
        fred_api_key="",
        http_client=client,
    )
    cpi_factor = next(f for f in get_default_macro_factors() if f.factor_id == "US_CPI_INDEX")
    obs, issues = adapter.fetch_series(cpi_factor, date(2025, 1, 1), date(2025, 3, 1))
    assert issues == []
    assert len(obs) == 2
    assert obs[0].observation_date == date(2025, 1, 1)
    assert obs[0].published_at_utc.date() == date(2025, 2, 14)
    assert obs[1].observation_date == date(2025, 2, 1)
    assert obs[1].published_at_utc.date() == date(2025, 3, 14)
    assert obs[1].return_1d is not None
    assert math.isclose(obs[1].return_1d, (319.082 - 317.671) / 317.671, rel_tol=1e-9)
    client.close()


def test_yahoo_macro_adapter_timezone_and_provenance(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter = YahooMacroAdapter(payload_store=RawPayloadStore(tmp_path))
    idx = pd.to_datetime(["2025-01-15", "2025-01-16"])
    df = pd.DataFrame({"Close": [24000.0, 24240.0], "Adj Close": [24000.0, 24240.0]}, index=idx)

    monkeypatch.setattr(adapter, "_download_history", lambda ticker, s, e: df)
    nifty = next(f for f in get_default_macro_factors() if f.factor_id == "NIFTY50_INDEX")
    obs, issues = adapter.fetch_series(nifty, date(2025, 1, 15), date(2025, 1, 16))

    assert issues == []
    assert len(obs) == 2
    assert obs[0].source_timezone == "Asia/Kolkata"
    assert obs[0].published_at_utc == datetime(2025, 1, 15, 10, 0, tzinfo=UTC)
    assert obs[1].published_at_utc == datetime(2025, 1, 16, 10, 0, tzinfo=UTC)
    assert obs[1].return_1d is not None and math.isclose(obs[1].return_1d, 0.01, rel_tol=1e-12)
    assert len(obs[0].payload_sha256) == 64
    assert Path(obs[0].raw_payload_reference).exists()
