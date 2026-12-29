import math
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from sqlalchemy import desc, select
from sqlalchemy.orm import Session

from pit_research.db.models import (
    CorporateAction,
    Entity,
    EventStudyResultRecord,
    Filing,
    SecurityIdentifier,
)
from pit_research.db.temporal import ensure_utc


@dataclass(frozen=True, slots=True)
class AnalyticsQuery:
    market: Literal["ALL", "US", "IN"] = "ALL"
    cohort: Literal["ALL", "ACTIVE", "DISTRESSED"] = "ALL"
    filing_type: str | None = None
    search: str | None = None
    result_status: str | None = None
    page: int = 1
    page_size: int = 25


def _opt_float(val: Any) -> float | None:
    if val is None:
        return None
    f = float(val)
    return f if math.isfinite(f) else None


def _resolve_historical_ticker(
    idents: Sequence[SecurityIdentifier],
    exchange: str,
    pub_utc: datetime,
    entity_id: UUID,
) -> str:
    exch_matches = [
        i
        for i in idents
        if i.exchange == exchange
        and i.ticker
        and ensure_utc(i.valid_from) <= pub_utc
        and (i.valid_to is None or pub_utc < ensure_utc(i.valid_to))
    ]
    if exch_matches:
        return str(exch_matches[0].ticker)
    any_valid = [
        i
        for i in idents
        if i.ticker
        and ensure_utc(i.valid_from) <= pub_utc
        and (i.valid_to is None or pub_utc < ensure_utc(i.valid_to))
    ]
    if any_valid:
        return str(any_valid[0].ticker)
    fallback_exch = [i for i in idents if i.exchange == exchange and i.ticker]
    if fallback_exch:
        return str(fallback_exch[0].ticker)
    any_ticker = [i for i in idents if i.ticker]
    if any_ticker:
        return str(any_ticker[0].ticker)
    return str(entity_id)[:8]


def _pick_representative_status(by_horizon: dict[int, dict[str, Any]]) -> str:
    if not by_horizon:
        return "INCOMPLETE"
    priority = (
        "LOOKAHEAD_REJECTED",
        "INVALID_PRICE",
        "DELISTED_PARTIAL",
        "SUSPENDED_PARTIAL",
        "NO_BENCHMARK_DATA",
        "INCOMPLETE",
        "COMPLETE",
    )
    statuses = {str(h_data["result_status"]) for h_data in by_horizon.values()}
    for st in priority:
        if st in statuses:
            return st
    return next(iter(statuses))


def build_event_study_analytics(session: Session, query: AnalyticsQuery) -> dict[str, Any]:
    rows = session.execute(
        select(EventStudyResultRecord, Filing, Entity)
        .join(Filing, Filing.filing_id == EventStudyResultRecord.event_id)
        .join(Entity, Entity.entity_id == EventStudyResultRecord.entity_id)
        .order_by(desc(EventStudyResultRecord.event_anchor_utc), EventStudyResultRecord.horizon_days.asc())
    ).all()

    available_types: set[str] = set()
    available_statuses: set[str] = set()

    entity_ids = {ent.entity_id for _, _, ent in rows}
    idents_by_entity: dict[UUID, list[SecurityIdentifier]] = {}
    if entity_ids:
        all_idents = (
            session.execute(select(SecurityIdentifier).where(SecurityIdentifier.entity_id.in_(entity_ids)))
            .scalars()
            .all()
        )
        for ident in all_idents:
            idents_by_entity.setdefault(ident.entity_id, []).append(ident)

    grouped: dict[UUID, dict[str, Any]] = {}
    for res, filing, entity in rows:
        available_types.add(filing.filing_type)
        available_statuses.add(res.result_status)

        ev_id = res.event_id
        if ev_id not in grouped:
            pub_utc = ensure_utc(filing.published_at_utc)
            hist_ticker = _resolve_historical_ticker(
                idents_by_entity.get(entity.entity_id, []),
                filing.exchange,
                pub_utc,
                entity.entity_id,
            )
            cohort = "ACTIVE" if entity.status == "ACTIVE" else "DISTRESSED"
            grouped[ev_id] = {
                "event_id": str(ev_id),
                "entity_id": str(entity.entity_id),
                "company_name": entity.legal_name,
                "historical_ticker": hist_ticker,
                "market": filing.market,
                "exchange": filing.exchange,
                "entity_status": entity.status,
                "cohort": cohort,
                "filing_type": filing.filing_type,
                "headline": filing.headline,
                "source_published_at": filing.source_published_at.isoformat(),
                "source_timezone": filing.source_timezone,
                "published_at_utc": pub_utc.isoformat(),
                "event_anchor_utc": ensure_utc(res.event_anchor_utc).isoformat(),
                "benchmark_id": res.benchmark_id,
                "sector_benchmark_id": res.sector_benchmark_id,
                "calculation_version": res.calculation_version,
                "calculated_at": ensure_utc(res.calculated_at).isoformat(),
                "source_provider": filing.source_provider,
                "source_record_id": filing.source_record_id,
                "delisted_in_window": False,
                "suspended_in_window": False,
                "missing_price_data": False,
                "missing_benchmark_data": False,
                "corporate_action_in_window": False,
                "horizons": {},
            }

        entry = grouped[ev_id]
        entry["delisted_in_window"] = entry["delisted_in_window"] or bool(res.delisted_in_window)
        entry["suspended_in_window"] = entry["suspended_in_window"] or bool(res.suspended_in_window)
        entry["missing_price_data"] = entry["missing_price_data"] or bool(res.missing_price_data)
        entry["missing_benchmark_data"] = entry["missing_benchmark_data"] or bool(res.missing_benchmark_data)
        entry["corporate_action_in_window"] = entry["corporate_action_in_window"] or bool(
            res.corporate_action_in_window
        )
        entry["horizons"][res.horizon_days] = {
            "horizon_days": res.horizon_days,
            "market_adjusted_ar": _opt_float(res.market_adjusted_ar),
            "sector_adjusted_ar": _opt_float(res.sector_adjusted_ar),
            "market_car": _opt_float(res.market_car),
            "sector_car": _opt_float(res.sector_car),
            "market_bhar": _opt_float(res.market_bhar),
            "sector_bhar": _opt_float(res.sector_bhar),
            "result_status": res.result_status,
            "delisted_in_window": bool(res.delisted_in_window),
            "suspended_in_window": bool(res.suspended_in_window),
            "missing_price_data": bool(res.missing_price_data),
            "missing_benchmark_data": bool(res.missing_benchmark_data),
            "corporate_action_in_window": bool(res.corporate_action_in_window),
            "data_quality_flags": res.data_quality_flags,
        }

    search_norm = query.search.strip().upper() if query.search and query.search.strip() else None
    ft_norm = query.filing_type.strip() if query.filing_type and query.filing_type not in ("", "ALL") else None
    st_norm = (
        query.result_status.strip().upper()
        if query.result_status and query.result_status.upper() not in ("", "ALL")
        else None
    )

    filtered: list[dict[str, Any]] = []
    for ev in grouped.values():
        ev["result_status"] = _pick_representative_status(ev["horizons"])
        if query.market != "ALL" and ev["market"] != query.market:
            continue
        if query.cohort != "ALL" and ev["cohort"] != query.cohort:
            continue
        if ft_norm is not None and ev["filing_type"] != ft_norm:
            continue
        if st_norm is not None and ev["result_status"] != st_norm:
            continue
        if search_norm is not None:
            haystack = f"{ev['historical_ticker']} {ev['company_name']} {ev['event_id']}".upper()
            if search_norm not in haystack:
                continue
        filtered.append(ev)

    horizon_comparison: list[dict[str, Any]] = []
    for mkt_scope in ("ALL", "US", "IN"):
        scoped_events = [e for e in filtered if mkt_scope == "ALL" or e["market"] == mkt_scope]
        for h in (1, 5, 30):
            h_rows = [e["horizons"][h] for e in scoped_events if h in e["horizons"]]
            m_cars = [r["market_car"] for r in h_rows if r["market_car"] is not None]
            m_bhars = [r["market_bhar"] for r in h_rows if r["market_bhar"] is not None]
            s_cars = [r["sector_car"] for r in h_rows if r["sector_car"] is not None]
            s_bhars = [r["sector_bhar"] for r in h_rows if r["sector_bhar"] is not None]
            horizon_comparison.append(
                {
                    "market": mkt_scope,
                    "horizon_days": h,
                    "n_total": len(h_rows),
                    "n_market_complete": len(m_cars),
                    "n_sector_complete": len(s_cars),
                    "incomplete_count": sum(1 for r in h_rows if r["result_status"] != "COMPLETE"),
                    "mean_market_car": sum(m_cars) / len(m_cars) if m_cars else None,
                    "mean_market_bhar": sum(m_bhars) / len(m_bhars) if m_bhars else None,
                    "mean_sector_car": sum(s_cars) / len(s_cars) if s_cars else None,
                    "mean_sector_bhar": sum(s_bhars) / len(s_bhars) if s_bhars else None,
                }
            )

    status_counts: dict[str, int] = {}
    dq_flags_summary = {
        "delisted_in_window": 0,
        "suspended_in_window": 0,
        "missing_price_data": 0,
        "missing_benchmark_data": 0,
        "corporate_action_in_window": 0,
    }
    for ev in filtered:
        st = ev["result_status"]
        status_counts[st] = status_counts.get(st, 0) + 1
        for k in dq_flags_summary:
            if ev[k]:
                dq_flags_summary[k] += 1

    distribution = [
        {
            "event_id": ev["event_id"],
            "ticker": ev["historical_ticker"],
            "market": ev["market"],
            "cohort": ev["cohort"],
            "result_status": ev["result_status"],
            "t1_market_car": ev["horizons"].get(1, {}).get("market_car"),
            "t1_market_bhar": ev["horizons"].get(1, {}).get("market_bhar"),
            "t1_sector_car": ev["horizons"].get(1, {}).get("sector_car"),
            "t1_sector_bhar": ev["horizons"].get(1, {}).get("sector_bhar"),
            "t5_market_car": ev["horizons"].get(5, {}).get("market_car"),
            "t5_market_bhar": ev["horizons"].get(5, {}).get("market_bhar"),
            "t5_sector_car": ev["horizons"].get(5, {}).get("sector_car"),
            "t5_sector_bhar": ev["horizons"].get(5, {}).get("sector_bhar"),
            "t30_market_car": ev["horizons"].get(30, {}).get("market_car"),
            "t30_market_bhar": ev["horizons"].get(30, {}).get("market_bhar"),
            "t30_sector_car": ev["horizons"].get(30, {}).get("sector_car"),
            "t30_sector_bhar": ev["horizons"].get(30, {}).get("sector_bhar"),
        }
        for ev in filtered[:1000]
    ]

    timeline = [
        {
            "event_id": ev["event_id"],
            "ticker": ev["historical_ticker"],
            "company_name": ev["company_name"],
            "market": ev["market"],
            "exchange": ev["exchange"],
            "cohort": ev["cohort"],
            "filing_type": ev["filing_type"],
            "event_anchor_utc": ev["event_anchor_utc"],
            "result_status": ev["result_status"],
            "corporate_action_in_window": ev["corporate_action_in_window"],
            "delisted_in_window": ev["delisted_in_window"],
            "t1_market_car": ev["horizons"].get(1, {}).get("market_car"),
            "t5_market_car": ev["horizons"].get(5, {}).get("market_car"),
            "t30_market_car": ev["horizons"].get(30, {}).get("market_car"),
            "t1_market_bhar": ev["horizons"].get(1, {}).get("market_bhar"),
            "t5_market_bhar": ev["horizons"].get(5, {}).get("market_bhar"),
            "t30_market_bhar": ev["horizons"].get(30, {}).get("market_bhar"),
            "t1_sector_car": ev["horizons"].get(1, {}).get("sector_car"),
            "t5_sector_car": ev["horizons"].get(5, {}).get("sector_car"),
            "t30_sector_car": ev["horizons"].get(30, {}).get("sector_car"),
            "t1_sector_bhar": ev["horizons"].get(1, {}).get("sector_bhar"),
            "t5_sector_bhar": ev["horizons"].get(5, {}).get("sector_bhar"),
            "t30_sector_bhar": ev["horizons"].get(30, {}).get("sector_bhar"),
        }
        for ev in reversed(filtered[:400])
    ]

    total_events = len(filtered)
    total_pages = max(1, (total_events + query.page_size - 1) // query.page_size)
    safe_page = min(max(1, query.page), total_pages)
    start_idx = (safe_page - 1) * query.page_size
    page_items = filtered[start_idx : start_idx + query.page_size]

    serialized_items = [
        {
            **{k: v for k, v in ev.items() if k != "horizons"},
            "horizons": {str(h_k): h_v for h_k, h_v in sorted(ev["horizons"].items())},
        }
        for ev in page_items
    ]

    return {
        "source": "mariadb",
        "total_events": total_events,
        "page": safe_page,
        "page_size": query.page_size,
        "total_pages": total_pages,
        "filters": {
            "markets": ["ALL", "US", "IN"],
            "cohorts": ["ALL", "ACTIVE", "DISTRESSED"],
            "available_filing_types": sorted(available_types),
            "available_statuses": sorted(available_statuses),
        },
        "summary": {
            "horizon_comparison": horizon_comparison,
            "data_quality_breakdown": status_counts,
            "flag_counts": dq_flags_summary,
        },
        "distribution": distribution,
        "timeline": timeline,
        "items": serialized_items,
    }


def get_event_study_event_detail(session: Session, event_id: UUID) -> dict[str, Any] | None:
    rows = session.execute(
        select(EventStudyResultRecord, Filing, Entity)
        .join(Filing, Filing.filing_id == EventStudyResultRecord.event_id)
        .join(Entity, Entity.entity_id == EventStudyResultRecord.entity_id)
        .where(EventStudyResultRecord.event_id == event_id)
        .order_by(EventStudyResultRecord.horizon_days.asc())
    ).all()
    if not rows:
        return None

    first_res, filing, entity = rows[0]
    pub_utc = ensure_utc(filing.published_at_utc)
    idents = (
        session.execute(select(SecurityIdentifier).where(SecurityIdentifier.entity_id == entity.entity_id))
        .scalars()
        .all()
    )
    hist_ticker = _resolve_historical_ticker(idents, filing.exchange, pub_utc, entity.entity_id)

    ca_rows = (
        session.execute(
            select(CorporateAction)
            .where(CorporateAction.entity_id == entity.entity_id)
            .order_by(CorporateAction.ex_date.asc())
        )
        .scalars()
        .all()
    )
    anchor_date = filing.next_exec_session_date
    window_cas = [
        {
            "action_id": str(ca.action_id),
            "action_type": ca.action_type,
            "ex_date": ca.ex_date.isoformat(),
            "announced_at": ca.announced_at.isoformat() if ca.announced_at else None,
            "effective_at": ca.effective_at.isoformat() if ca.effective_at else None,
            "split_ratio": _opt_float(ca.split_ratio),
            "cash_amount": _opt_float(ca.cash_amount),
            "currency": ca.currency,
            "adjustment_methodology": ca.adjustment_methodology,
            "source_provider": ca.source_provider,
            "source_record_id": ca.source_record_id,
        }
        for ca in ca_rows
        if ca.ex_date >= anchor_date
    ][:20]

    horizons_map: dict[str, Any] = {}
    for res, _, _ in rows:
        horizons_map[str(res.horizon_days)] = {
            "result_id": str(res.result_id),
            "horizon_days": res.horizon_days,
            "market_adjusted_ar": _opt_float(res.market_adjusted_ar),
            "sector_adjusted_ar": _opt_float(res.sector_adjusted_ar),
            "market_car": _opt_float(res.market_car),
            "sector_car": _opt_float(res.sector_car),
            "market_bhar": _opt_float(res.market_bhar),
            "sector_bhar": _opt_float(res.sector_bhar),
            "delisted_in_window": bool(res.delisted_in_window),
            "suspended_in_window": bool(res.suspended_in_window),
            "missing_price_data": bool(res.missing_price_data),
            "missing_benchmark_data": bool(res.missing_benchmark_data),
            "corporate_action_in_window": bool(res.corporate_action_in_window),
            "result_status": res.result_status,
            "data_quality_flags": res.data_quality_flags,
            "calculation_version": res.calculation_version,
            "calculated_at": ensure_utc(res.calculated_at).isoformat(),
        }

    return {
        "event_id": str(filing.filing_id),
        "entity_id": str(entity.entity_id),
        "company_name": entity.legal_name,
        "historical_ticker": hist_ticker,
        "market": filing.market,
        "exchange": filing.exchange,
        "entity_status": entity.status,
        "cohort": "ACTIVE" if entity.status == "ACTIVE" else "DISTRESSED",
        "filing_type": filing.filing_type,
        "headline": filing.headline,
        "reporting_period_end": filing.reporting_period_end.isoformat() if filing.reporting_period_end else None,
        "source_published_at": filing.source_published_at.isoformat(),
        "source_timezone": filing.source_timezone,
        "published_at_utc": pub_utc.isoformat(),
        "next_exec_session_open_utc": ensure_utc(filing.next_exec_session_open_utc).isoformat(),
        "next_exec_session_date": filing.next_exec_session_date.isoformat(),
        "calendar_version": filing.calendar_version,
        "benchmark_id": first_res.benchmark_id,
        "sector_benchmark_id": first_res.sector_benchmark_id,
        "delisted_in_window": any(bool(r.delisted_in_window) for r, _, _ in rows),
        "suspended_in_window": any(bool(r.suspended_in_window) for r, _, _ in rows),
        "corporate_action_in_window": any(bool(r.corporate_action_in_window) for r, _, _ in rows),
        "corporate_actions": window_cas,
        "horizons": horizons_map,
        "provenance": {
            "source_provider": filing.source_provider,
            "source_record_id": filing.source_record_id,
            "accession_number": filing.accession_number,
            "source_url": filing.source_url,
            "raw_payload_reference": filing.raw_payload_reference,
            "payload_sha256": filing.payload_sha256,
            "retrieved_at": ensure_utc(filing.retrieved_at).isoformat(),
            "processing_version": filing.processing_version,
            "ingestion_status": filing.ingestion_status,
            "document_metadata": filing.document_metadata,
        },
        "calculation_version": first_res.calculation_version,
        "calculated_at": ensure_utc(first_res.calculated_at).isoformat(),
    }
