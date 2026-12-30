from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any
from unittest.mock import MagicMock, patch
from uuid import UUID, uuid4
from zoneinfo import ZoneInfo

import pytest

from pit_research.calendars import map_to_next_exec_session
from pit_research.db.models import Entity, Filing, SecurityIdentifier
from pit_research.db.temporal import OPEN_ENDED_VALID_TO
from pit_research.forensics.india_detectors import (
    INDIA_RULE_VALID_FROM,
    RULE_IN_AUDITOR_RESIGNATION_QUALIFIED,
    RULE_IN_CREDIT_RATING_DISTRESS,
    RULE_IN_GOVERNANCE_KMP_TURNOVER,
    RULE_IN_PROMOTER_PLEDGE_SAST,
    RULE_IN_SEBI_REG33_LATE_RESULTS,
    IndiaForensicWorker,
    evaluate_auditor_resignation_qualified,
    evaluate_credit_rating_distress,
    evaluate_governance_kmp_turnover,
    evaluate_promoter_pledge_sast,
    evaluate_sebi_reg33_late_results,
    get_india_forensic_rules,
    run_india_forensic_detection,
)
from pit_research.ingestion.contracts import EntityTarget
from pit_research.phase2.contracts import BaseForensicWorker

IST = ZoneInfo("Asia/Kolkata")


@dataclass(frozen=True)
class FakeIndiaFiling:
    filing_id: UUID
    entity_id: UUID
    filing_type: str
    headline: str | None
    source_published_at: datetime
    published_at_utc: datetime
    next_exec_session_open_utc: datetime
    source_record_id: str
    market: str = "IN"
    exchange: str = "XNSE"
    reporting_period_end: date | None = None
    source_timezone: str = "Asia/Kolkata"
    source_provider: str = "nse_india"
    retrieved_at: datetime = field(default_factory=lambda: datetime(2026, 12, 30, 6, 0, tzinfo=UTC))
    raw_payload_reference: str = "data/raw/nse_india/sample.json"
    payload_sha256: str = "a" * 64
    document_metadata: dict[str, Any] | None = None


def _make_target(ticker: str, entity_id: UUID | None = None, status: str = "ACTIVE") -> EntityTarget:
    return EntityTarget(
        entity_id=entity_id or uuid4(),
        market="IN",
        exchange="XNSE",
        ticker=ticker,
        isin="INE002A01018",
        currency="INR",
        entity_type="EQUITY",
        status=status,
    )


def _make_filing(
    entity_id: UUID,
    filing_type: str,
    headline: str | None,
    published_ist: datetime,
    *,
    exchange: str = "XNSE",
    source_provider: str = "nse_india",
    source_record_id: str = "REC-1",
    reporting_period_end: date | None = None,
    document_metadata: dict[str, Any] | None = None,
    next_exec_override: datetime | None = None,
) -> FakeIndiaFiling:
    pub_utc = published_ist.astimezone(UTC)
    exec_open = next_exec_override or map_to_next_exec_session(exchange, pub_utc).next_exec_session_open_utc
    return FakeIndiaFiling(
        filing_id=uuid4(),
        entity_id=entity_id,
        exchange=exchange,
        filing_type=filing_type,
        headline=headline,
        reporting_period_end=reporting_period_end,
        source_published_at=published_ist,
        source_timezone="Asia/Kolkata",
        published_at_utc=pub_utc,
        next_exec_session_open_utc=exec_open,
        source_provider=source_provider,
        source_record_id=source_record_id,
        document_metadata=document_metadata,
    )


def test_canonical_india_rules_and_protocol() -> None:
    rules = get_india_forensic_rules()
    assert len(rules) == 5
    by_id = {r.rule_id: r for r in rules}
    assert set(by_id) == {
        RULE_IN_AUDITOR_RESIGNATION_QUALIFIED,
        RULE_IN_SEBI_REG33_LATE_RESULTS,
        RULE_IN_PROMOTER_PLEDGE_SAST,
        RULE_IN_CREDIT_RATING_DISTRESS,
        RULE_IN_GOVERNANCE_KMP_TURNOVER,
    }
    assert by_id[RULE_IN_AUDITOR_RESIGNATION_QUALIFIED].category == "AUDITOR"
    assert by_id[RULE_IN_AUDITOR_RESIGNATION_QUALIFIED].severity == "CRITICAL"
    assert by_id[RULE_IN_SEBI_REG33_LATE_RESULTS].category == "LATE_FILING"
    assert by_id[RULE_IN_SEBI_REG33_LATE_RESULTS].severity == "HIGH"
    assert by_id[RULE_IN_PROMOTER_PLEDGE_SAST].category == "INSIDER_PLEDGE"
    assert by_id[RULE_IN_PROMOTER_PLEDGE_SAST].severity == "HIGH"
    assert by_id[RULE_IN_CREDIT_RATING_DISTRESS].category == "RATING_DISTRESS"
    assert by_id[RULE_IN_CREDIT_RATING_DISTRESS].severity == "CRITICAL"
    assert by_id[RULE_IN_GOVERNANCE_KMP_TURNOVER].category == "GOVERNANCE"
    assert by_id[RULE_IN_GOVERNANCE_KMP_TURNOVER].severity == "MEDIUM"

    for rule in rules:
        assert rule.market == "IN"
        assert rule.rule_version == "v1.0.0"
        assert rule.valid_from == INDIA_RULE_VALID_FROM
        assert rule.valid_to == OPEN_ENDED_VALID_TO

    worker = IndiaForensicWorker()
    assert isinstance(worker, BaseForensicWorker)


def test_auditor_resignation_qualified_detector() -> None:
    resigned = evaluate_auditor_resignation_qualified(
        "Change in Auditors",
        "Resignation of Statutory Auditor M/s XYZ & Co with immediate effect.",
    )
    assert resigned.triggered is True
    assert "AUDITOR_RESIGNATION" in resigned.matched_signals
    assert "CHANGE_IN_AUDITORS_DISCLOSURE" in resigned.matched_signals
    assert resigned.score == Decimal("1.000000")

    qualified = evaluate_auditor_resignation_qualified(
        "Outcome of Board Meeting",
        "Statement on Impact of Audit Qualifications with Modified Opinion for FY2025.",
    )
    assert qualified.triggered is True
    assert "MODIFIED_OR_QUALIFIED_OPINION" in qualified.matched_signals
    assert qualified.score == Decimal("0.900000")

    nse_change = evaluate_auditor_resignation_qualified(
        "Change in Auditors",
        "Company has informed the Exchange regarding Change in Auditors of the company.",
    )
    assert nse_change.triggered is True
    assert nse_change.matched_signals == ("CHANGE_IN_AUDITORS_DISCLOSURE",)
    assert nse_change.score == Decimal("0.750000")

    routine = evaluate_auditor_resignation_qualified(
        "Appointment",
        "Appointment of M/s ABC Associates as Secretarial Auditor for a term of 5 years.",
    )
    assert routine.triggered is False
    assert routine.detection_status == "CLEARED"


def test_sebi_reg33_late_results_ist_boundaries_and_no_guessing() -> None:
    on_time_q = evaluate_sebi_reg33_late_results(
        "Outcome of Board Meeting",
        "Unaudited financial results for the quarter and half year ended September 30, 2025",
        published_at_utc=datetime(2025, 11, 14, 18, 29, tzinfo=UTC),
    )
    assert on_time_q.triggered is False
    assert on_time_q.reporting_period_end == date(2025, 9, 30)

    late_q_ist_rollover = evaluate_sebi_reg33_late_results(
        "Outcome of Board Meeting",
        "Unaudited financial results for the quarter and half year ended September 30, 2025",
        published_at_utc=datetime(2025, 11, 14, 19, 0, tzinfo=UTC),
    )
    assert late_q_ist_rollover.triggered is True
    assert late_q_ist_rollover.matched_signals == ("REG33_QUARTERLY_LATE",)
    assert late_q_ist_rollover.reporting_period_end == date(2025, 9, 30)
    assert late_q_ist_rollover.evidence_details["published_ist_date"] == "2025-11-15"
    assert late_q_ist_rollover.evidence_details["days_after_period_end"] == 46
    assert late_q_ist_rollover.evidence_details["days_overdue"] == 1
    assert late_q_ist_rollover.score == Decimal("0.660000")

    on_time_annual = evaluate_sebi_reg33_late_results(
        "Financial Results",
        "Audited standalone and consolidated financial results for the quarter and year ended 31 March 2025",
        published_at_utc=datetime(2025, 5, 30, 12, 30, tzinfo=UTC),
    )
    assert on_time_annual.triggered is False
    assert on_time_annual.reporting_period_end == date(2025, 3, 31)

    late_annual = evaluate_sebi_reg33_late_results(
        "Financial Results",
        "Audited standalone and consolidated financial results for the quarter and year ended 31 March 2025",
        published_at_utc=datetime(2025, 6, 5, 10, 0, tzinfo=UTC),
    )
    assert late_annual.triggered is True
    assert late_annual.matched_signals == ("REG33_ANNUAL_LATE",)
    assert late_annual.evidence_details["days_after_period_end"] == 66
    assert late_annual.evidence_details["days_overdue"] == 6
    assert late_annual.score == Decimal("0.710000")

    explicit_delay = evaluate_sebi_reg33_late_results(
        "General Updates",
        "Intimation under Reg 30 regarding delay in submission of financial results under Regulation 33.",
        published_at_utc=datetime(2025, 5, 29, 10, 0, tzinfo=UTC),
    )
    assert explicit_delay.triggered is True
    assert explicit_delay.matched_signals == ("REG33_EXPLICIT_DELAY_DISCLOSURE",)

    unverifiable = evaluate_sebi_reg33_late_results(
        "Financial Results",
        "Financial results approved by the Board.",
        published_at_utc=datetime(2025, 12, 1, 10, 0, tzinfo=UTC),
    )
    assert unverifiable.triggered is False

    audio_call = evaluate_sebi_reg33_late_results(
        "Analysts/Institutional Investor Meet/Con. Call Updates",
        "Audio recording of Earnings Call for the Un-audited Financial Results for the Quarter ended June 30, 2025",
        published_at_utc=datetime(2025, 9, 15, 10, 0, tzinfo=UTC),
    )
    assert audio_call.triggered is False


def test_promoter_pledge_sast_detector() -> None:
    reg31 = evaluate_promoter_pledge_sast(
        "Insider Trading / SAST",
        "The Exchange has received Disclosure under Regulation 31(1) and 31(2) of SEBI (SAST) Regulations, 2011",
        document_metadata={"subcatname": "Disclosures under Reg. 31(1) and 31(2) of SEBI (SAST) Regulations, 2011"},
    )
    assert reg31.triggered is True
    assert "REG31_ENCUMBRANCE" in reg31.matched_signals

    invoked = evaluate_promoter_pledge_sast(
        "Disclosure under SEBI Takeover Regulations",
        "Invocation of pledge on 5,000,000 promoter shares by debenture trustee under SEBI SAST Reg 29(2).",
    )
    assert invoked.triggered is True
    assert "PLEDGE_INVOCATION" in invoked.matched_signals
    assert "SAST_DISTRESS_ALERT" in invoked.matched_signals
    assert invoked.score == Decimal("1.000000")

    trading_window = evaluate_promoter_pledge_sast(
        "Insider Trading / SAST",
        "Closure of Trading Window for dealing in securities of the Bank.",
        document_metadata={"subcatname": "Closure of Trading Window"},
    )
    assert trading_window.triggered is False

    annual_31_4 = evaluate_promoter_pledge_sast(
        "Disclosure under SEBI Takeover Regulations",
        "Promoter has submitted Disclosure under Regulation 31(4) of SEBI (SAST) Regulations, 2011.",
    )
    assert annual_31_4.triggered is False


def test_credit_rating_distress_detector() -> None:
    default_rating = evaluate_credit_rating_distress(
        "Credit Rating- Revision",
        "CARE Ratings revised long term instrument rating to CARE D on account of ongoing delays.",
    )
    assert default_rating.triggered is True
    assert "RATING_DEFAULT" in default_rating.matched_signals
    assert default_rating.score == Decimal("1.000000")

    nclt = evaluate_credit_rating_distress(
        "NCLT/ Court Convened Meeting",
        "Initiation of CIRP before NCLT and imposition of moratorium under IBC; resolution plan awaited.",
    )
    assert nclt.triggered is True
    assert "INSOLVENCY_NCLT_CIRP" in nclt.matched_signals

    downgrade_watch = evaluate_credit_rating_distress(
        "Credit Rating",
        "ICRA downgraded NCD rating and placed on Credit Watch with Negative Implications.",
    )
    assert downgrade_watch.triggered is True
    assert "RATING_DOWNGRADE" in downgrade_watch.matched_signals
    assert "CREDIT_WATCH_NEGATIVE" in downgrade_watch.matched_signals

    routine_rating = evaluate_credit_rating_distress(
        "Credit Rating- New",
        "Intimation of inaugural credit ratings assigned by CRISIL and ESG Rating update.",
    )
    assert routine_rating.triggered is False


def test_governance_kmp_turnover_detector() -> None:
    kmp_resign = evaluate_governance_kmp_turnover(
        "Resignation",
        "Resignation of Managing Director and Chief Financial Officer of the company w.e.f. close of business.",
    )
    assert kmp_resign.triggered is True
    assert "KMP_CESSATION_RESIGNATION" in kmp_resign.matched_signals

    sebi_order = evaluate_governance_kmp_turnover(
        "Action(s) taken or orders passed",
        "SEBI adjudication order passed imposing monetary penalty on the company.",
    )
    assert sebi_order.triggered is True
    assert "REGULATORY_ENFORCEMENT_ACTION" in sebi_order.matched_signals
    assert sebi_order.score == Decimal("0.850000")

    ind_dir_retirement = evaluate_governance_kmp_turnover(
        "Cessation",
        "Cessation of Mr X as Non-Executive Independent Director upon completion of second term.",
    )
    assert ind_dir_retirement.triggered is False


def test_empty_filings_no_fabrication_for_dhfl_and_hdfc() -> None:
    rules = get_india_forensic_rules()
    dhfl_id = uuid4()
    hdfc_id = uuid4()
    worker = IndiaForensicWorker(filings_by_entity={dhfl_id: [], hdfc_id: []})
    as_of = datetime(2026, 12, 30, 12, 0, tzinfo=UTC)

    for ticker, eid in (("DHFL", dhfl_id), ("HDFC", hdfc_id)):
        target = _make_target(ticker, entity_id=eid, status="DELISTED")
        res = worker.detect_for_entity(target, rules, as_of)
        assert res.entities_evaluated == 1
        assert res.flags_triggered == 0
        assert res.candidates == []
        assert len(res.issues) == 1
        assert res.issues[0].startswith("NO_FILINGS_AVAILABLE:")
        assert ticker in res.issues[0]


def test_pit_ist_to_utc_exec_session_and_deterministic_scoring() -> None:
    rules = get_india_forensic_rules()
    eid = uuid4()
    target = _make_target("YESBANK", entity_id=eid)

    friday_post_market_ist = datetime(2026, 10, 16, 17, 30, tzinfo=IST)
    sunday_future_ist = datetime(2026, 10, 18, 11, 0, tzinfo=IST)

    f1 = _make_filing(
        eid,
        "Credit Rating- Revision",
        "CARE Ratings downgraded Tier II bonds to CARE D and placed under Credit Watch Negative.",
        friday_post_market_ist,
        source_record_id="YESBANK:1001",
    )
    f_future = _make_filing(
        eid,
        "Action(s) taken or orders passed",
        "RBI order passed under Banking Regulation Act.",
        sunday_future_ist,
        source_record_id="YESBANK:1002",
    )

    worker = IndiaForensicWorker(filings_by_entity={eid: [f1, f_future]})
    as_of = datetime(2026, 10, 17, 0, 0, tzinfo=UTC)

    with pytest.raises(ValueError, match="Naive datetime"):
        worker.detect_for_entity(target, rules, datetime(2026, 10, 17, 0, 0))

    res1 = worker.detect_for_entity(target, rules, as_of)
    res2 = worker.detect_for_entity(target, rules, as_of)

    assert res1.flags_triggered == 1
    assert res1.candidates == res2.candidates

    flag = res1.candidates[0]
    assert flag.filing_id == f1.filing_id
    assert flag.source_provider == "nse_india"
    assert flag.source_record_id == "YESBANK:1001"
    assert flag.raw_payload_reference == f1.raw_payload_reference
    assert flag.payload_sha256 == f1.payload_sha256
    assert flag.source_timezone == "Asia/Kolkata"
    assert flag.published_at_utc == datetime(2026, 10, 16, 12, 0, tzinfo=UTC)
    assert flag.next_exec_session_open_utc >= flag.published_at_utc
    assert flag.next_exec_session_open_utc == datetime(2026, 10, 19, 3, 45, tzinfo=UTC)
    assert flag.evidence_json["source_published_at_ist"].endswith("+05:30")
    assert flag.score == Decimal("1.000000")


def test_run_india_forensic_detection_with_mocked_session() -> None:
    rel_id = uuid4()
    yes_id = uuid4()
    dhfl_id = uuid4()
    hdfc_id = uuid4()

    entities = [
        Entity(
            entity_id=dhfl_id,
            entity_type="EQUITY",
            primary_country="IN",
            legal_name="Dewan Housing Finance Corporation Limited",
            country="IN",
            status="DELISTED",
            isin="INE202B01012",
            source_provider="nse_archives",
            source_record_id="DHFL",
            raw_payload_ref="ref",
            processing_version="0.1.0",
        ),
        Entity(
            entity_id=hdfc_id,
            entity_type="EQUITY",
            primary_country="IN",
            legal_name="Housing Development Finance Corporation Limited",
            country="IN",
            status="MERGED",
            isin="INE001A01036",
            source_provider="nse_archives",
            source_record_id="HDFC",
            raw_payload_ref="ref",
            processing_version="0.1.0",
        ),
        Entity(
            entity_id=rel_id,
            entity_type="EQUITY",
            primary_country="IN",
            legal_name="Reliance Industries Limited",
            country="IN",
            status="ACTIVE",
            isin="INE002A01018",
            source_provider="nse_archives",
            source_record_id="RELIANCE",
            raw_payload_ref="ref",
            processing_version="0.1.0",
        ),
        Entity(
            entity_id=yes_id,
            entity_type="EQUITY",
            primary_country="IN",
            legal_name="Yes Bank Limited",
            country="IN",
            status="RECONSTRUCTED",
            isin="INE528G01035",
            source_provider="nse_archives",
            source_record_id="YESBANK",
            raw_payload_ref="ref",
            processing_version="0.1.0",
        ),
    ]

    tickers = {dhfl_id: "DHFL", hdfc_id: "HDFC", rel_id: "RELIANCE", yes_id: "YESBANK"}
    pub_ist = datetime(2026, 10, 16, 16, 0, tzinfo=IST)
    pub_utc = pub_ist.astimezone(UTC)
    exec_open = map_to_next_exec_session("XNSE", pub_utc).next_exec_session_open_utc

    filings_by_eid: dict[UUID, list[Filing]] = {
        dhfl_id: [],
        hdfc_id: [],
        rel_id: [
            Filing(
                filing_id=uuid4(),
                entity_id=rel_id,
                market="IN",
                exchange="XNSE",
                filing_type="General Updates",
                headline="Reliance Industries Limited informed Exchange about routine product launch.",
                source_published_at=pub_utc,
                source_timezone="Asia/Kolkata",
                published_at_utc=pub_utc,
                next_exec_session_open_utc=exec_open,
                next_exec_session_date=exec_open.date(),
                source_provider="nse_india",
                source_record_id="RELIANCE:1",
                retrieved_at=pub_utc,
                raw_payload_reference="data/raw/nse_india/rel.json",
                payload_sha256="b" * 64,
                processing_version="0.1.0",
            )
        ],
        yes_id: [
            Filing(
                filing_id=uuid4(),
                entity_id=yes_id,
                market="IN",
                exchange="XNSE",
                filing_type="General Updates",
                headline="Yes Bank Reconstruction Scheme notification and RBI moratorium update.",
                source_published_at=pub_utc,
                source_timezone="Asia/Kolkata",
                published_at_utc=pub_utc,
                next_exec_session_open_utc=exec_open,
                next_exec_session_date=exec_open.date(),
                source_provider="nse_india",
                source_record_id="YESBANK:99",
                retrieved_at=pub_utc,
                raw_payload_reference="data/raw/nse_india/yes.json",
                payload_sha256="c" * 64,
                processing_version="0.1.0",
            )
        ],
    }

    ident_queue = [
        SecurityIdentifier(
            identifier_id=uuid4(),
            entity_id=e.entity_id,
            ticker=tickers[e.entity_id],
            exchange="XNSE",
            valid_from=datetime(2020, 1, 1, tzinfo=UTC),
            source_provider="nse_archives",
            source_record_id=tickers[e.entity_id],
            raw_payload_ref="ref",
            processing_version="0.1.0",
        )
        for e in entities
    ]
    filing_queue = [
        filings_by_eid[dhfl_id],
        filings_by_eid[hdfc_id],
        filings_by_eid[rel_id],
        filings_by_eid[yes_id],
    ]

    class _ScalarResult:
        def __init__(self, items: list[Any]) -> None:
            self._items = items

        def all(self) -> list[Any]:
            return self._items

        def first(self) -> Any:
            return self._items[0] if self._items else None

    class _ExecResult:
        def __init__(self, items: list[Any]) -> None:
            self._items = items

        def scalars(self) -> _ScalarResult:
            return _ScalarResult(self._items)

    session = MagicMock()
    exec_results = [_ExecResult(entities)]
    for ident, flist in zip(ident_queue, filing_queue, strict=True):
        exec_results.append(_ExecResult([ident]))
        exec_results.append(_ExecResult(flist))
    session.execute.side_effect = exec_results

    with (
        patch("pit_research.forensics.india_detectors.upsert_forensic_rule_versions", return_value=5) as mock_rules,
        patch("pit_research.forensics.india_detectors.upsert_forensic_flags", return_value=1) as mock_flags,
    ):
        report = run_india_forensic_detection(session, as_of_utc=datetime(2026, 12, 30, 12, 0, tzinfo=UTC))

    mock_rules.assert_called_once()
    mock_flags.assert_called_once()
    assert report.rules_upserted == 5
    assert report.flags_persisted == 1
    assert report.entities_evaluated == 4
    assert report.entities_with_filings == 2
    assert report.entities_with_zero_filings == 2
    assert report.zero_filing_entities == ["DHFL", "HDFC"]
    assert report.flags_triggered == 1
    assert report.candidates[0].entity_id == yes_id
    assert report.candidates[0].rule_id == RULE_IN_CREDIT_RATING_DISTRESS
    assert all(c.entity_id not in (dhfl_id, hdfc_id) for c in report.candidates)
