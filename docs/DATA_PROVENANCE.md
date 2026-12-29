# Data Provenance, Ingestion Architecture & Integrity Policy

## 1. Point-in-Time Provenance Guarantees

Every ingested record in MariaDB (`pit_research` / `pit_research_test`) preserves immutable provenance and availability metadata:

- **Source Identifiers**: `source_provider` (`sec_edgar`, `nse_india`, `bse_india`, `yfinance`, `dalalos`) and deterministic `source_record_id` (e.g., SEC accession number, `NSE:<symbol>:<seq_id>`, `BSE:<scrip_code>:<NEWSID>`, `<symbol>:<trade_date>`).
- **Publication vs. Period End vs. Retrieval Separation**:
  - `source_published_at` & `source_timezone`: original source timestamp in native timezone (`America/New_York` for US SEC EDGAR filings; `Asia/Kolkata` for Indian NSE/BSE announcements).
  - `published_at_utc`: normalized UTC publication instant (`acceptanceDateTime` for SEC EDGAR; dissemination/announcement timestamp for NSE/BSE). Missing or unparseable source publication timestamps are rejected as `PARSING_FAILURE` and are never substituted with `reporting_period_end` or `retrieved_at`.
  - `next_exec_session_open_utc` & `next_exec_session_date`: earliest eligible trading session open with `next_exec_session_open_utc >= published_at_utc`, mapped via `exchange_calendars` / `exchange_calendar` (`XNYS`, `XNAS`, `XNSE`, `XBOM`) and persisted with `calendar_version` and `calendar_session_id`.
  - `retrieved_at`: UTC ingestion timestamp.
- **Immutable Raw Payloads**: All raw JSON/XML payloads are content-addressed in `RawPayloadStore` (`data/raw/<provider>/<category>/<YYYY-MM-DD>/<sha256>.<ext>`) with `raw_payload_reference` and `payload_sha256`.
- **Execution Auditability**: `ingestion_runs` tracks pipeline run metrics, while `ingestion_checkpoints` persists per-`(entity_id, exchange, source_provider, data_domain)` status, cursors, counts, and structured failure taxonomies.

---

## 2. Live Data Sources & Provider Specifications

### 2.1 US Market Filings — `sec_edgar` (`SecEdgarWorker` / `UsEdgarWorker`)
- **Endpoints**:
  - `https://data.sec.gov/submissions/CIK{cik10}.json` (recent submissions + entity metadata/formerNames)
  - `https://data.sec.gov/submissions/{archive_file}` (paginated `filings.files[]` historical archives)
  - `https://www.sec.gov/Archives/edgar/data/{cik_num}/{acc_clean}/FilingSummary.xml` & `index.json` (optional XBRL summary metadata persisted in `filings.document_metadata`)
- **Supported Forms**: `10-K`, `10-Q`, `8-K`, `4`, `DEF 14A`, `25`, `25-NSE`, plus `/A` amendments.
- **Rate Limits & Fair Access**: Enforces SEC EDGAR fair-access `User-Agent` containing contact email and `ConfigurableRateLimiter` capped at `<= 8.0` req/s, paired with `request_with_retry` exponential backoff + jitter on HTTP `429`/`5xx`/timeouts (honoring `Retry-After`).
- **Known Source Coverage Findings (`SANDBOX_48_V1`)**:
  - First Republic Bank (`FRC`, CIK `0001132979`) was FDIC-regulated rather than an SEC-reporting 10-K/10-Q/8-K issuer; EDGAR submissions contain only `SC 13G`/`40-6B/A` records and are explicitly flagged as `NO_SOURCE_RECORD`.
  - Pre-2007 SEC filings fall prior to `exchange_calendars` `XNYS`/`XNAS` coverage (`2007-01-03`) and are flagged `HISTORICAL_COVERAGE_UNAVAILABLE`.

### 2.2 India Market Announcements — `nse_india` (`NseIndiaAdapter` / `IndiaMarketWorker`)
- **Endpoints**:
  - Session warm-up: `https://www.nseindia.com`
  - Corporate announcements: `https://www.nseindia.com/api/corporate-announcements` (`from_date`/`to_date` in `DD-MM-YYYY`)
  - Equity master CSV: `https://archives.nseindia.com/content/equities/EQUITY_L.csv`
- **Transport & Rate Limits**: Plain `httpx` requests to `www.nseindia.com` are blocked by Akamai WAF (HTTP `403`); `NseIndiaAdapter` uses `curl_cffi` TLS browser-impersonation with cookie warm-up and `ConfigurableRateLimiter` (`<= 2.0` req/s) + exponential backoff retry. `www.nseindia.com/api/corp-info` returns HTTP `404` and is not relied upon.
- **Timestamps**: Native `Asia/Kolkata` strings (`an_dt` / `sort_date`) are parsed to timezone-aware IST (`document_metadata.source_published_at_ist`) and normalized to UTC (`published_at_utc`) before mapping to `XNSE` next execution session.

### 2.3 India Market Announcements — `bse_india` (`BseIndiaAdapter` / `IndiaMarketWorker`)
- **Endpoints**:
  - Session warm-up: `https://www.bseindia.com/`
  - Scrip master resolution (Active / Suspended / Delisted): `https://api.bseindia.com/BseIndiaAPI/api/ListofScripData/w`
  - Corporate announcements: `https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w`
  - Attachment PDFs: `https://www.bseindia.com/xml-data/corpfiling/AttachLive/{ATTACHMENTNAME}` (recent) and `AttachHis/{ATTACHMENTNAME}` (historical archive)
- **Pagination & Window Constraints**: BSE rejects announcement queries spanning >365 days with HTTP `400`; `BseIndiaAdapter` automatically chunks requests into `<= 360`-day windows and paginates using `Table1[0]["ROWCNT"]`.
- **Identifier Resolution**: Resolves BSE scrip codes dynamically across Active, Suspended, and Delisted masters via `ISIN` or symbol (covering `DHFL`, `HDFC`, `JETAIRWAYS`, `YESBANK`, and all 20 active Nifty 50 constituents).

### 2.4 Cross-Market EOD OHLCV & Corporate Actions — `yfinance` (`YahooFinancePriceProvider`)
- **Methodology**: Persists both `RAW_UNADJUSTED` (raw market close/OHLC) and `SPLIT_AND_DIVIDEND_TOTAL_RETURN` (derived via `Adj Close / Close` ratio) in `eod_prices`, plus `CASH_DIVIDEND`, `SPLIT`, and `REVERSE_SPLIT` records in `corporate_actions`.
- **Ticker Normalization**: US dotted class tickers normalize for Yahoo (`BRK.B` -> `BRK-B`); Indian equities try `.NS` / `.BO` candidates.
- **Completed-Session Missing-Bar Integrity**: Only closed sessions (`session_close_utc <= retrieved_at`) without returned bars are flagged `is_missing = true` (`MISSING_BAR`). Future/unclosed sessions are never marked missing.
- **Known Coverage Gaps**: Delisted/acquired tickers with purged Yahoo Finance histories (`SIVB`, `FRC`, `TWTR`, `DHFL`, `HDFC`, and partially `JETAIRWAYS` / `BBBY` depending on lookback window) return empty history and are recorded as `HISTORICAL_COVERAGE_UNAVAILABLE`.

### 2.5 DalalOS Provider — `dalalos` (`DalalOsProviderAdapter`)
- **Package & Environment Status**: `dalalos` is NOT installed in `.venv` and does not exist natively in the codebase. The PyPI `dalalos==0.1.0` package wraps a hosted commercial REST API (`https://mcp.dalalos.in/v1`).
- **Observed API Limitations & Requirements**:
  - Requires `DALALOS_API_KEY` (unconfigured environments receive HTTP `401`; metered accounts exhaust credits with HTTP `402`).
  - Covers BSE announcements only (no direct NSE announcements endpoint).
  - Caps daily `price_history` at `1825` days / `750` bars (longer spans degrade to weekly bars) and caps `financials`/`shareholding` at 10 years.
- **Isolation Policy**: `DalalOsProviderAdapter` is strictly isolated from live NSE/BSE/Yahoo adapters. When `DALALOS_API_KEY` is absent or the service rejects access, it returns `status="BLOCKED"` with `failure_reason="SOURCE_INACCESSIBLE"` and never synthesizes or substitutes fallback records.

---

## 3. Standardized Status & Failure Taxonomy

All adapters (`FilingProviderAdapter`, `PriceProviderAdapter`, `BaseMarketWorker`) and `ingestion_checkpoints` emit standardized statuses and failure reasons defined in `src/pit_research/ingestion/contracts.py`:

- **Worker / Checkpoint Statuses**: `OK`, `PARTIAL`, `BLOCKED`, `FAILED`.
- **Failure Reasons (`FailureReason`)**:
  - `NO_SOURCE_RECORD`: Source responded cleanly (`200`/`404`) with zero matching filings/bars for the requested window (e.g., `FRC` SEC form filter).
  - `SOURCE_INACCESSIBLE`: HTTP `401`/`403`/`429`, WAF block, missing API key (`dalalos`), or network transport failure after retry exhaustion.
  - `UNSUPPORTED_IDENTIFIER`: Missing/invalid CIK, BSE scrip code, or non-equity identifier for a filing-only endpoint.
  - `HISTORICAL_COVERAGE_UNAVAILABLE`: Delisted/acquired entity with unavailable historical price series (`SIVB`, `FRC`, `TWTR`, `DHFL`, `HDFC`) or filing date outside exchange calendar bounds (`< 2007-01-03`).
  - `PARSING_FAILURE`: Missing/malformed `acceptanceDateTime`, `NEWS_DT`/`NEWSID`, `an_dt`, or malformed JSON/XML payload.

---

## 4. Operational Commands & Audit Reports

- **US Ingestion**: `uv run pit ingest-us --lookback-days 730`
- **India Ingestion**: `uv run pit ingest-in --lookback-days 730`
- **Full `SANDBOX_48_V1` Pipeline + Reports**: `uv run pit ingest-sandbox-48 --lookback-days 730`
- **Generated Artifacts**:
  - `reports/ingestion/coverage_report.json`: Per-market, per-provider, and per-entity coverage metrics plus `DataQualityVerifier` DB audit outcomes.
  - `reports/ingestion/failure_report.json`: Aggregated `failure_reason` counts, non-`OK` `ingestion_checkpoints`, missing OHLCV bar summaries, and structured issue logs.
