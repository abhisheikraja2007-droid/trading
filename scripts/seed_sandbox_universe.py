from __future__ import annotations

import argparse
from datetime import UTC, datetime
from pathlib import Path

from pit_research.config import get_settings
from pit_research.db.engine import session_scope
from pit_research.universe.db_loader import (
    generate_universe_reports,
    load_universe_bundle,
    validate_bundle,
    validate_universe_in_db,
)
from pit_research.universe.definitions import SANDBOX_48_UNIVERSE_NAME
from pit_research.universe.live_discovery import discover_sandbox_universe_48


def run_seed_and_validate(
    universe_name: str = SANDBOX_48_UNIVERSE_NAME,
    report_dir: Path = Path("reports/universe"),
) -> int:
    settings = get_settings()
    logs: list[str] = [f"[{datetime.now(UTC).isoformat()}] Starting live sandbox discovery for {universe_name}"]
    bundle = discover_sandbox_universe_48(
        universe_name=universe_name,
        raw_payload_dir=settings.raw_payload_dir,
        sec_user_agent=settings.sec_user_agent,
    )
    logs.append(
        f"[{datetime.now(UTC).isoformat()}] Discovered {len(bundle.entities)} entities, "
        f"{len(bundle.metadata_history)} metadata intervals, "
        f"{len(bundle.identifiers)} identifier intervals, "
        f"{len(bundle.corporate_actions)} corporate actions, "
        f"{len(bundle.missing_identifiers)} reported missing identifiers."
    )

    bundle_report = validate_bundle(bundle)
    logs.append(
        f"[{datetime.now(UTC).isoformat()}] Pre-load bundle validation passed={bundle_report.passed} "
        f"failures={bundle_report.failures}"
    )
    if not bundle_report.passed:
        generate_universe_reports(bundle, bundle_report, report_dir, logs)
        print(bundle_report.model_dump_json(indent=2))
        return 1

    with session_scope() as session:
        counts = load_universe_bundle(
            session,
            bundle,
            processing_version=settings.processing_version,
        )
    logs.append(f"[{datetime.now(UTC).isoformat()}] Database upsert counts: {counts}")

    with session_scope() as session:
        db_report = validate_universe_in_db(session, universe_name)
    logs.append(
        f"[{datetime.now(UTC).isoformat()}] DB validation passed={db_report.passed} "
        f"US_CIK={db_report.us_sec_cik_coverage} IN_ISIN={db_report.in_isin_coverage} "
        f"US_ISIN={db_report.us_isin_coverage} failures={db_report.failures}"
    )

    paths = generate_universe_reports(bundle, db_report, report_dir, logs)
    logs.append(f"[{datetime.now(UTC).isoformat()}] Generated reports: { {k: str(v) for k, v in paths.items()} }")
    (report_dir / "seed_execution.log").write_text("\n".join(logs) + "\n", encoding="utf-8")

    print(db_report.model_dump_json(indent=2))
    return 0 if db_report.passed else 1


def main() -> None:
    parser = argparse.ArgumentParser(description="Seed and validate the 48-entity PiT sandbox universe.")
    parser.add_argument("--universe-name", default=SANDBOX_48_UNIVERSE_NAME)
    parser.add_argument("--report-dir", default="reports/universe")
    args = parser.parse_args()
    raise SystemExit(run_seed_and_validate(universe_name=args.universe_name, report_dir=Path(args.report_dir)))


if __name__ == "__main__":
    main()
