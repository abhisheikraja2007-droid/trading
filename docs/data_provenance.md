# Data Provenance & Integrity Policy

## Provenance Fields

Every ingested record persists:
- `source_provider`: e.g. `sec_edgar`, `bse_india`, `nse_india`, `yfinance`, `sandbox_registry_v1`.
- `source_record_id`: provider-native deterministic identifier (e.g. SEC accession number, BSE `NEWSID`, `<symbol>:<date>`).
- `source_published_at` & `source_timezone`: original publication timestamp and IANA timezone (`America/New_York` or `Asia/Kolkata`).
- `published_at_utc`: normalized UTC publication timestamp (never substituted with `period_end_date`).
- `next_exec_session_open_utc`: earliest eligible session open strictly after `published_at_utc`.
- `retrieved_at_utc`: UTC ingestion timestamp.
- `raw_payload_ref` & `payload_sha256`: path and SHA-256 digest in the immutable `RawPayloadStore`.
- `processing_version` & `data_quality_status`: pipeline version and explicit validation status.

## Adjustment Methodologies

`ohlcv_daily` separates price series explicitly by `adjustment_methodology`:
- `RAW_UNADJUSTED`: unadjusted historical trade prices.
- `SPLIT_AND_DIVIDEND_TOTAL_RETURN`: back-adjusted total-return series derived from `Adj Close`.

## Failure Transparency

- Missing trading sessions are materialized with `is_missing = true` and `data_quality_status = 'MISSING_BAR'` or logged in `data_quality_audit`.
- Anti-bot / rate-limit responses (HTTP `401`/`403`/`429`) emit `status = "BLOCKED"` without bypassing protections.
- Isolated synthetic fixtures are tagged explicitly and never written into historical research tables.
