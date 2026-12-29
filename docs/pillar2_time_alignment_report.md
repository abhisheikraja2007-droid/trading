# Pillar 2: Time-Alignment Technical Report

## 1. Exchange & Timezone Configuration

| Exchange | Canonical MIC | IANA Timezone | Regular Open (Local) | Regular Close (Local) | Half-Day Close | Calendar Source |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| NYSE | `XNYS` | `America/New_York` | `09:30` | `16:00` | `13:00` | `exchange_calendars:XNYS` |
| NASDAQ | `XNAS` | `America/New_York` | `09:30` | `16:00` | `13:00` | `exchange_calendars:XNAS` |
| NSE | `XNSE` | `Asia/Kolkata` | `09:15` | `15:30` | — | `exchange_calendars:XBOM` + `calendar_overrides` |
| BSE | `XBOM` | `Asia/Kolkata` | `09:15` | `15:30` | — | `exchange_calendars:XBOM` + `calendar_overrides` |

- Zero fixed EST/EDT UTC offsets are used anywhere in the codebase; all US and Indian conversions use Python `zoneinfo.ZoneInfo` (`America/New_York`, `Asia/Kolkata`) converted to UTC `DATETIME(6)` in MariaDB.

## 2. Deterministic Execution Mapping (`map_to_next_exec_session_open_utc`)

- Enforces timezone-aware inputs (`ensure_utc` raises `ValueError` on naive `datetime`).
- Evaluates trading sessions (`is_trading_day = 1`) ordered by `session_open_utc ASC`:
  - `published_at_utc <= session_open_utc`: eligible at that session's `session_open_utc` (`next_exec_session_open_utc >= published_at_utc`).
  - `published_at_utc > session_open_utc`: advances to the next eligible trading session (`REGULAR`, `HALF_DAY`, or `SPECIAL`), skipping weekends and `HOLIDAY` records.
- Persists `calendar_version`, `calendar_session_id`, and `execution_mapping_audit` rows so subsequent calendar updates never rewrite historical filing execution timestamps.

## 3. Verified Boundary Coverage

All 18 boundary scenarios in [test_calendars.py](file:///home/abhisheik/Projects/Trading/tests/unit/test_calendars.py) and live MariaDB version-auditability tests in [test_calendar_integration.py](file:///home/abhisheik/Projects/Trading/tests/integration/test_calendar_integration.py) pass:
- `T_open - 1s`, `T_open`, `T_open + 1s`, intra-session, `T_close`, `T_close + 1s` for both US (`NYSE`/`NASDAQ`) and India (`NSE`/`BSE`).
- Friday post-close, Saturday, Sunday, US/India full holidays, US early-close half-days (`2025-07-03`), and `SPECIAL` override sessions.
- US DST spring-forward (`2025-03-07 EST` → `2025-03-10 EDT`) and fall-back (`2025-10-31 EDT` → `2025-11-03 EST`).
- Cross-market ADR/dual-listed announcements (`14:00 UTC` mapping simultaneously across `XNSE` and `XNYS`).
