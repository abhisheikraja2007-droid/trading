---
description: Permanent workspace engineering constitution (Rules 1-12) for the Point-in-Time Financial Research Platform.
trigger: always_on
---

# Permanent Engineering Rules — PiT Financial Research Platform

1. **Temporal Integrity:** Never use naive `datetime` objects; persist all timestamps in UTC (`DATETIME(6)`); use IANA timezones (`America/New_York`, `Asia/Kolkata`) for all market-local conversions.
2. **No Look-Ahead Bias:** Never use reporting period end as filing availability; never use current ticker mappings for historical queries; never use current index membership as historical membership without verification.
3. **Identifier Immutability:** Entity UUIDs are permanent; model ticker changes and corporate restructuring temporally over `[valid_from, valid_to)`.
4. **Data Provenance:** Every externally sourced record must retain traceable source attribution, original timestamp/timezone, retrieval timestamp, and immutable raw payload reference (`RawPayloadStore`).
5. **No Fabricated Data:** Never invent historical prices, identifiers, announcements, filing timestamps, exchange holidays, or corporate actions.
6. **Idempotency:** Every ingestion and persistence pipeline must be safe to rerun without duplicating records.
7. **Test-First Financial Logic:** Temporal mapping, corporate actions, abnormal returns (`AR`/`CAR`/`BHAR`), and benchmark alignment must have automated tests.
8. **No Silent Data Loss:** Explicitly flag missing records, delistings, suspensions, and incomplete windows; never impute missing returns as zero.
9. **Documented Mathematics:** Never treat `CAR` and `BHAR` as interchangeable; document return conventions and prevent double-adjustment.
10. **Change Control:** Inspect diffs before declaring completion and require passing lint, type checks, and tests before committing.
11. **Agent Coordination:** Respect shared interfaces, database contracts, and Alembic migration ownership.
12. **Completion Honesty:** Never claim successful implementation without observed command, test, and database execution evidence.
13. **Phase 2 Application-Time Periods & Leakage Prevention:** New temporal tables use MariaDB `PERIOD FOR app_period (valid_from, valid_to)` + `WITHOUT OVERLAPS` (`9999-12-31 23:59:59.999999` sentinel); forensic flags require live source lineage; walk-forward validation enforces chronological purge+embargo gaps (`>= 30` sessions) with zero future feature leakage.
