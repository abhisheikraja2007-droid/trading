from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal
from uuid import UUID

import httpx
from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from forensics.india_detectors import IndiaForensicLiveClient, run_india_step1_detection
from forensics.models import (
    Step1DetectorReport,
    Step1FlagStatus,
    Step1ForensicFlag,
    Step1Market,
)
from forensics.rule_engine import (
    ForensicRuleRegistry,
    get_default_registry,
    query_step1_flags_as_of,
    sync_step1_rule_versions,
    upsert_step1_forensic_flags,
)
from forensics.us_detectors import run_us_step1_detection
from pit_research.config import get_settings
from pit_research.db.models import ForensicFlag
from pit_research.db.temporal import ensure_utc
from pit_research.ingestion.base import RawPayloadStore


class ForensicServiceSummary(BaseModel):
    executed_at_utc: datetime
    market: Literal["ALL", "US", "IN"]
    rules_synced: int = 0
    entities_evaluated: int = 0
    flags_detected: int = 0
    flags_persisted: int = 0
    by_flag_type: dict[str, int] = Field(default_factory=dict)
    by_flag_status: dict[str, int] = Field(default_factory=dict)
    by_severity_level: dict[str, int] = Field(default_factory=dict)
    diagnostics: list[dict[str, Any]] = Field(default_factory=list)


class ForensicService:
    def __init__(
        self,
        registry: ForensicRuleRegistry | None = None,
        payload_store: RawPayloadStore | None = None,
    ) -> None:
        settings = get_settings()
        self.registry = registry or get_default_registry()
        self.payload_store = payload_store or RawPayloadStore(Path(settings.raw_payload_dir))

    def execute_and_persist(
        self,
        session: Session,
        *,
        market: Literal["ALL", "US", "IN"] = "ALL",
        as_of_utc: datetime | None = None,
        include_live_feeds: bool = False,
        fetch_documents: bool = False,
        fetch_xbrl: bool = False,
        include_cleared_sbc: bool = False,
        http_client: httpx.Client | None = None,
        india_live_client: IndiaForensicLiveClient | None = None,
        persist: bool = True,
    ) -> ForensicServiceSummary:
        cutoff_utc = ensure_utc(as_of_utc) if as_of_utc is not None else datetime.now(UTC)
        active_rules = self.registry.list_rules(as_of_utc=cutoff_utc)
        rules_synced = sync_step1_rule_versions(session, active_rules) if persist else len(active_rules)

        reports: list[Step1DetectorReport] = []
        if market in ("ALL", "US"):
            reports.append(
                run_us_step1_detection(
                    session,
                    as_of_utc=cutoff_utc,
                    rules=active_rules,
                    payload_store=self.payload_store,
                    include_live_feeds=include_live_feeds,
                    fetch_documents=fetch_documents,
                    fetch_xbrl=fetch_xbrl,
                    http_client=http_client,
                    include_cleared_sbc=include_cleared_sbc,
                )
            )
        if market in ("ALL", "IN"):
            reports.append(
                run_india_step1_detection(
                    session,
                    as_of_utc=cutoff_utc,
                    rules=active_rules,
                    payload_store=self.payload_store,
                    include_live_feeds=include_live_feeds,
                    live_client=india_live_client,
                    persist=False,
                )
            )

        deduped: dict[tuple[UUID, str, str, str, str], Step1ForensicFlag] = {}
        diagnostics: list[dict[str, Any]] = []
        entities_evaluated = 0
        for rep in reports:
            entities_evaluated += rep.entities_evaluated
            diagnostics.extend(rep.diagnostics)
            for flag in rep.flags:
                key = (
                    flag.entity_id,
                    flag.flag_type,
                    flag.rule_version,
                    flag.source_provider,
                    flag.source_record_id,
                )
                deduped[key] = flag

        final_flags = list(deduped.values())
        persisted = (
            upsert_step1_forensic_flags(session, final_flags, verified_at_utc=cutoff_utc)
            if persist and final_flags
            else 0
        )

        by_type: dict[str, int] = {}
        by_status: dict[str, int] = {}
        by_severity: dict[str, int] = {}
        for flag in final_flags:
            by_type[flag.flag_type] = by_type.get(flag.flag_type, 0) + 1
            by_status[flag.flag_status] = by_status.get(flag.flag_status, 0) + 1
            by_severity[flag.severity_level] = by_severity.get(flag.severity_level, 0) + 1

        return ForensicServiceSummary(
            executed_at_utc=cutoff_utc,
            market=market,
            rules_synced=rules_synced,
            entities_evaluated=entities_evaluated,
            flags_detected=len(final_flags),
            flags_persisted=persisted,
            by_flag_type=by_type,
            by_flag_status=by_status,
            by_severity_level=by_severity,
            diagnostics=diagnostics,
        )

    def query_as_of(
        self,
        session: Session,
        *,
        entity_id: UUID | None = None,
        as_of_utc: datetime | None = None,
        market: Step1Market | None = None,
        flag_type: str | None = None,
        statuses: Sequence[Step1FlagStatus] | None = None,
    ) -> list[ForensicFlag]:
        return query_step1_flags_as_of(
            session,
            entity_id=entity_id,
            as_of_utc=as_of_utc,
            market=market,
            flag_type=flag_type,
            statuses=statuses,
        )
