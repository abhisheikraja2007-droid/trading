from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text

from forensics.india_detectors import (
    FLAG_IN_AUDITOR_RESIGNATION,
    FLAG_IN_PROMOTER_PLEDGE_SPIKE,
    FLAG_IN_RPT_EXPOSURE,
    FLAG_IN_SEBI_ORDER,
    FLAG_IN_STANDALONE_CONSOLIDATED_DIVERGENCE,
    FinancialResultPeriodRecord,
    PromoterPledgeObservation,
    RptFinancialInput,
    build_promoter_pledge_observations,
    classify_auditor_announcement,
    evaluate_auditor_resignation_filings,
    evaluate_promoter_pledge_spikes,
    evaluate_rpt_filings_and_inputs,
    evaluate_rpt_record,
    evaluate_sebi_orders_and_announcements,
    evaluate_standalone_consolidated_divergence,
    get_step1_india_rules,
    match_entity_conservatively,
    normalize_inr_amount,
    parse_nse_financial_results_payload,
    parse_nse_financial_xbrl,
    parse_nse_shp_xbrl,
    parse_sebi_listing_html,
    parse_sebi_rss_xml,
    run_india_step1_detection,
)
from forensics.models import RuleConfigRecord
from forensics.rule_engine import query_step1_flags_as_of, sync_step1_rule_versions, upsert_step1_forensic_flags
from pit_research.calendars import map_to_next_exec_session
from pit_research.config import get_settings
from pit_research.db.engine import get_engine, session_scope
from pit_research.db.temporal import ensure_utc
from pit_research.ingestion.base import RawPayloadStore


@dataclass(frozen=True)
class FakeIndiaFiling:
    filing_id: UUID
    entity_id: UUID
    market: str
    exchange: str
    filing_type: str
    headline: str | None
    reporting_period_end: date | None
    source_published_at: datetime
    source_timezone: str
    published_at_utc: datetime
    next_exec_session_open_utc: datetime
    source_provider: str
    source_record_id: str
    source_url: str | None
    raw_payload_reference: str
    payload_sha256: str
    document_metadata: dict[str, Any] | None = field(default=None)


def _rule_by_type(flag_type: str, **override_params: Any) -> RuleConfigRecord:
    base = {r.flag_type: r for r in get_step1_india_rules()}[flag_type]
    if not override_params:
        return base
    merged = {**base.parameters, **override_params}
    return base.model_copy(update={"parameters": merged})


def _make_filing(
    entity_id: UUID,
    filing_type: str,
    headline: str,
    pub_utc: datetime,
    source_record_id: str = "NSE:1",
    source_url: str | None = "https://nsearchives.nseindia.in/corporate/sample.pdf",
    doc_meta: dict[str, Any] | None = None,
) -> FakeIndiaFiling:
    mapped = map_to_next_exec_session("XNSE", pub_utc)
    return FakeIndiaFiling(
        filing_id=uuid4(),
        entity_id=entity_id,
        market="IN",
        exchange="XNSE",
        filing_type=filing_type,
        headline=headline,
        reporting_period_end=None,
        source_published_at=pub_utc,
        source_timezone="Asia/Kolkata",
        published_at_utc=pub_utc,
        next_exec_session_open_utc=mapped.next_exec_session_open_utc,
        source_provider="nse_india",
        source_record_id=source_record_id,
        source_url=source_url,
        raw_payload_reference="data/raw/nse_india/sample.json",
        payload_sha256="a" * 64,
        document_metadata=doc_meta,
    )


def test_auditor_resignation_vs_rotation_and_extraction() -> None:
    eid = uuid4()
    pub_resign = datetime(2025, 6, 12, 11, 30, tzinfo=UTC)
    pub_rotate = datetime(2025, 6, 13, 11, 30, tzinfo=UTC)

    resign_filing = _make_filing(
        eid,
        "Change in Auditors",
        (
            "Resignation of Statutory Auditor M/s BSR & Co. LLP, Chartered Accountants "
            "w.e.f. 15-Jun-2025 due to commercial fee disagreement."
        ),
        pub_resign,
        source_record_id="YESBANK:AUD_RESIGN_1",
    )
    removal_filing = _make_filing(
        eid,
        "Change in Auditors",
        "Removal of Statutory Auditor M/s ABC & Associates w.e.f. 20-Jun-2025",
        pub_resign,
        source_record_id="YESBANK:AUD_REMOVE_1",
    )
    rotation_filing = _make_filing(
        eid,
        "General Updates",
        "Appointment of Statutory Auditors Walker Chandiok & Co LLP Pursuant to Mandatory Auditor Rotation",
        pub_rotate,
        source_record_id="SUNPHARMA:AUD_ROT_1",
    )
    retirement_filing = _make_filing(
        eid,
        "Change in Auditors",
        "Retirement of Statutory Auditor M/s XYZ & Co. on completion of tenure",
        pub_rotate,
        source_record_id="TCS:AUD_RET_1",
    )
    secretarial_filing = _make_filing(
        eid,
        "Appointment",
        "Appointment of M/s BMP & Co. LLP as Secretarial Auditors for a term of 5 consecutive years",
        pub_rotate,
        source_record_id="TITAN:SEC_AUD_1",
    )
    generic_filing = _make_filing(
        eid,
        "Change in Auditors",
        "Titan Company Limited has informed the Exchange regarding Change in Auditors of the company.",
        pub_rotate,
        source_record_id="TITAN:GEN_CHG_1",
    )

    c_resign = classify_auditor_announcement(resign_filing.filing_type, resign_filing.headline)
    assert c_resign.disposition == "RESIGNATION"
    assert c_resign.is_adverse is True
    assert c_resign.auditor_identity is not None
    assert "BSR" in c_resign.auditor_identity
    assert c_resign.effective_date == date(2025, 6, 15)
    assert c_resign.reason_for_resignation is not None
    assert "commercial fee disagreement" in c_resign.reason_for_resignation.lower()

    rule = _rule_by_type(FLAG_IN_AUDITOR_RESIGNATION)
    flags = evaluate_auditor_resignation_filings(
        [resign_filing, removal_filing, rotation_filing, retirement_filing, secretarial_filing, generic_filing],
        rule,
        as_of_utc=datetime(2025, 6, 30, 0, 0, tzinfo=UTC),
    )

    by_rec = {f.source_record_id: f for f in flags}
    assert "YESBANK:AUD_RESIGN_1" in by_rec
    assert by_rec["YESBANK:AUD_RESIGN_1"].flag_status == "ACTIVE"
    assert by_rec["YESBANK:AUD_RESIGN_1"].severity_level == "CRITICAL"
    assert by_rec["YESBANK:AUD_RESIGN_1"].next_exec_session_open_utc >= pub_resign
    assert "YESBANK:AUD_REMOVE_1" in by_rec
    assert by_rec["YESBANK:AUD_REMOVE_1"].flag_status == "ACTIVE"
    assert "SUNPHARMA:AUD_ROT_1" not in by_rec
    assert "TCS:AUD_RET_1" not in by_rec
    assert "TITAN:SEC_AUD_1" not in by_rec
    assert by_rec["TITAN:GEN_CHG_1"].flag_status == "INDETERMINATE"

    as_of_early = evaluate_auditor_resignation_filings(
        [resign_filing, generic_filing],
        rule,
        as_of_utc=datetime(2025, 6, 12, 12, 0, tzinfo=UTC),
    )
    assert len(as_of_early) == 1
    assert as_of_early[0].source_record_id == "YESBANK:AUD_RESIGN_1"


def test_rpt_math_units_separation_guards_and_indeterminate_pdf() -> None:
    eid = uuid4()
    rule = _rule_by_type(FLAG_IN_RPT_EXPOSURE)
    t_curr = datetime(2025, 10, 18, 12, 0, tzinfo=UTC)
    t_prev = datetime(2024, 10, 18, 12, 0, tzinfo=UTC)

    assert normalize_inr_amount(Decimal("12.5"), "CRORES") == Decimal("125000000.0")
    assert normalize_inr_amount(Decimal("1250"), "LAKHS") == Decimal("125000000")

    prior = RptFinancialInput(
        entity_id=eid,
        source_record_id="RPT_2024_CONSOL_HY",
        source_ref="https://nsearchives.nseindia.in/rpt2024.xml",
        payload_sha256="b" * 64,
        filed_at_utc=t_prev,
        source_published_at=t_prev,
        reporting_period_end=date(2024, 9, 30),
        basis="CONSOLIDATED",
        period_kind="HALF_YEARLY",
        is_cumulative=True,
        rpt_amount_raw=Decimal("50"),
        rpt_unit="CRORES",
        total_revenue_raw=Decimal("1000"),
        revenue_unit="CRORES",
        net_worth_raw=Decimal("800"),
        net_worth_unit="CRORES",
    )
    curr_breach = RptFinancialInput(
        entity_id=eid,
        source_record_id="RPT_2025_CONSOL_HY",
        source_ref="https://nsearchives.nseindia.in/rpt2025.xml",
        payload_sha256="c" * 64,
        filed_at_utc=t_curr,
        source_published_at=t_curr,
        reporting_period_end=date(2025, 9, 30),
        basis="CONSOLIDATED",
        period_kind="HALF_YEARLY",
        is_cumulative=True,
        rpt_amount_raw=Decimal("15000"),
        rpt_unit="LAKHS",
        total_revenue_raw=Decimal("1000"),
        revenue_unit="CRORES",
        net_worth_raw=Decimal("800"),
        net_worth_unit="CRORES",
    )
    curr_standalone_safe = RptFinancialInput(
        entity_id=eid,
        source_record_id="RPT_2025_STAND_HY",
        source_ref="https://nsearchives.nseindia.in/rpt2025_stand.xml",
        payload_sha256="d" * 64,
        filed_at_utc=t_curr,
        source_published_at=t_curr,
        reporting_period_end=date(2025, 9, 30),
        basis="STANDALONE",
        period_kind="HALF_YEARLY",
        is_cumulative=True,
        rpt_amount_raw=Decimal("5"),
        rpt_unit="CRORES",
        total_revenue_raw=Decimal("500"),
        revenue_unit="CRORES",
        net_worth_raw=Decimal("400"),
        net_worth_unit="CRORES",
    )
    zero_denom = RptFinancialInput(
        entity_id=eid,
        source_record_id="RPT_2025_ZERO_DENOM",
        source_ref="https://nsearchives.nseindia.in/rpt2025_zero.xml",
        payload_sha256="e" * 64,
        filed_at_utc=t_curr,
        source_published_at=t_curr,
        reporting_period_end=date(2025, 9, 30),
        basis="STANDALONE",
        period_kind="QUARTERLY",
        rpt_amount_raw=Decimal("20"),
        rpt_unit="CRORES",
        total_revenue_raw=Decimal("0"),
        revenue_unit="CRORES",
        net_worth_raw=Decimal("-10"),
        net_worth_unit="CRORES",
    )

    f_breach = evaluate_rpt_record(curr_breach, rule, prior_year_record=prior)
    assert f_breach is not None
    assert f_breach.flag_status == "ACTIVE"
    assert f_breach.metric_value == Decimal("0.187500")
    assert f_breach.evidence["yoy_unusual_increase"] is True
    assert f_breach.evidence["yoy_increase_ratio"] == "2.000000"

    assert evaluate_rpt_record(curr_standalone_safe, rule, prior_year_record=prior) is None

    f_zero = evaluate_rpt_record(zero_denom, rule)
    assert f_zero is not None
    assert f_zero.flag_status == "INDETERMINATE"
    assert f_zero.metric_value is None
    assert f_zero.evidence["non_positive_or_missing_denominators"] is True

    pdf_rpt_filing = _make_filing(
        eid,
        "Related Party Transactions",
        "Yes Bank Limited has informed the Exchange about related Party Transactions",
        t_curr,
        source_record_id="YESBANK:RPT_PDF_1",
        doc_meta={"has_xbrl": False},
    )
    all_flags = evaluate_rpt_filings_and_inputs(
        [pdf_rpt_filing],
        [prior, curr_breach, curr_standalone_safe],
        rule,
        as_of_utc=datetime(2025, 11, 1, tzinfo=UTC),
    )
    by_id = {f.source_record_id: f for f in all_flags}
    assert by_id["RPT_2025_CONSOL_HY"].flag_status == "ACTIVE"
    assert by_id["YESBANK:RPT_PDF_1"].flag_status == "INDETERMINATE"
    assert by_id["YESBANK:RPT_PDF_1"].metric_value is None


def test_standalone_vs_consolidated_divergence_and_xbrl_parsing() -> None:
    eid = uuid4()
    rule = _rule_by_type(FLAG_IN_STANDALONE_CONSOLIDATED_DIVERGENCE)

    indas_xbrl = b"""<?xml version="1.0" encoding="UTF-8"?>
    <xbrli:xbrl xmlns:xbrli="http://www.xbrl.org/2003/instance"
                xmlns:in-bse-fin="http://www.bseindia.com/xbrl/fin/2020-03-31/in-bse-fin">
      <in-bse-fin:RevenueFromOperations contextRef="OneD" unitRef="INR">1000000000.00</in-bse-fin:RevenueFromOperations>
      <in-bse-fin:ProfitLossForPeriod contextRef="OneD" unitRef="INR">87210000000.00</in-bse-fin:ProfitLossForPeriod>
      <in-bse-fin:DebtEquityRatio contextRef="OneD" unitRef="pure">0.45</in-bse-fin:DebtEquityRatio>
    </xbrli:xbrl>"""
    parsed_xbrl = parse_nse_financial_xbrl(indas_xbrl)
    assert parsed_xbrl["pat_inr"] == Decimal("87210000000.00")
    assert parsed_xbrl["debt_equity_ratio"] == Decimal("0.45")

    raw_rows = [
        {
            "symbol": "TESTCO",
            "consolidated": "Consolidated",
            "cumulative": "Non-cumulative",
            "relatingTo": "Third Quarter",
            "audited": "Un-Audited",
            "fromDate": "01-Oct-2024",
            "toDate": "31-Dec-2024",
            "broadCastDate": "25-Jan-2025 15:03:27",
            "params": "P_CONSOL_Q3",
            "seqNumber": "1001",
        },
        {
            "symbol": "TESTCO",
            "consolidated": "Non-Consolidated",
            "cumulative": "Non-cumulative",
            "relatingTo": "Third Quarter",
            "audited": "Un-Audited",
            "fromDate": "01-Oct-2024",
            "toDate": "31-Dec-2024",
            "broadCastDate": "25-Jan-2025 14:58:27",
            "params": "P_STAND_Q3",
            "seqNumber": "1000",
        },
        {
            "symbol": "TESTCO",
            "consolidated": "Consolidated",
            "cumulative": "Cumulative",
            "relatingTo": "Third Quarter",
            "audited": "Un-Audited",
            "fromDate": "01-Apr-2024",
            "toDate": "31-Dec-2024",
            "broadCastDate": "25-Jan-2025 15:05:00",
            "params": "P_CONSOL_9M",
            "seqNumber": "1002",
        },
    ]
    cmp_map = {
        "P_CONSOL_Q3": {"re_net_profit": "1000", "re_debt_eqt_rat": "2.0"},
        "P_STAND_Q3": {"re_net_profit": "2000", "re_debt_eqt_rat": "0.5"},
        "P_CONSOL_9M": {"re_net_profit": "3000"},
    }
    parsed_periods = parse_nse_financial_results_payload(raw_rows, "TESTCO", "raw_ref", "f" * 64, cmp_map)

    extra_neg_and_zero = [
        FinancialResultPeriodRecord(
            symbol="TESTCO",
            basis="CONSOLIDATED",
            from_date=date(2025, 1, 1),
            to_date=date(2025, 3, 31),
            is_cumulative=False,
            filed_at_utc=datetime(2025, 4, 25, 10, 0, tzinfo=UTC),
            source_published_at=datetime(2025, 4, 25, 10, 0, tzinfo=UTC),
            source_record_id="TESTCO:Q4_C",
            source_ref="ref",
            payload_sha256="f" * 64,
            pat_inr=Decimal("-500000000"),
            is_restated=True,
        ),
        FinancialResultPeriodRecord(
            symbol="TESTCO",
            basis="STANDALONE",
            from_date=date(2025, 1, 1),
            to_date=date(2025, 3, 31),
            is_cumulative=False,
            filed_at_utc=datetime(2025, 4, 25, 10, 5, tzinfo=UTC),
            source_published_at=datetime(2025, 4, 25, 10, 5, tzinfo=UTC),
            source_record_id="TESTCO:Q4_S",
            source_ref="ref",
            payload_sha256="f" * 64,
            pat_inr=Decimal("300000000"),
        ),
        FinancialResultPeriodRecord(
            symbol="TESTCO",
            basis="CONSOLIDATED",
            from_date=date(2025, 4, 1),
            to_date=date(2025, 6, 30),
            is_cumulative=False,
            filed_at_utc=datetime(2025, 7, 25, 10, 0, tzinfo=UTC),
            source_published_at=datetime(2025, 7, 25, 10, 0, tzinfo=UTC),
            source_record_id="TESTCO:Q1_C",
            source_ref="ref",
            payload_sha256="f" * 64,
            pat_inr=Decimal("0"),
        ),
        FinancialResultPeriodRecord(
            symbol="TESTCO",
            basis="STANDALONE",
            from_date=date(2025, 4, 1),
            to_date=date(2025, 6, 30),
            is_cumulative=False,
            filed_at_utc=datetime(2025, 7, 25, 10, 5, tzinfo=UTC),
            source_published_at=datetime(2025, 7, 25, 10, 5, tzinfo=UTC),
            source_record_id="TESTCO:Q1_S",
            source_ref="ref",
            payload_sha256="f" * 64,
            pat_inr=Decimal("10000000"),
        ),
    ]

    flags = evaluate_standalone_consolidated_divergence(
        eid,
        "XNSE",
        [*parsed_periods, *extra_neg_and_zero],
        rule,
        as_of_utc=datetime(2025, 8, 1, tzinfo=UTC),
    )
    by_period = {f.reporting_period_end: f for f in flags if f.source_record_id.endswith((":QTR", ":ZERO_PAT"))}
    assert by_period[date(2024, 12, 31)].flag_status == "ACTIVE"
    assert by_period[date(2024, 12, 31)].evidence["pat_divergence_ratio"] == "1.000000"
    assert by_period[date(2025, 3, 31)].flag_status == "ACTIVE"
    assert by_period[date(2025, 3, 31)].evidence["sign_divergent"] is True
    assert by_period[date(2025, 3, 31)].evidence["restated_statement"] is True
    assert by_period[date(2025, 6, 30)].flag_status == "INDETERMINATE"
    assert by_period[date(2025, 6, 30)].metric_value is None
    assert any(f.flag_status == "INDETERMINATE" and "MISSING_STANDALONE" in f.source_record_id for f in flags)


def test_promoter_pledge_denominator_separation_and_spike_thresholds() -> None:
    eid = uuid4()
    shp_xml = (
        b'<?xml version="1.0" encoding="UTF-8"?>\n'
        b'<xbrli:xbrl xmlns:xbrli="http://www.xbrl.org/2003/instance"\n'
        b'            xmlns:in-bse-shp="http://www.bseindia.com/xbrl/shp/2025-10">\n'
        b'  <in-bse-shp:NumberOfShares\n'
        b'      contextRef="ShareholdingOfPromoterAndPromoterGroup_ContextI">500000</in-bse-shp:NumberOfShares>\n'
        b'  <in-bse-shp:ShareholdingAsAPercentageOfTotalNumberOfShares\n'
        b'      contextRef="ShareholdingOfPromoterAndPromoterGroup_ContextI">'
        b"0.50</in-bse-shp:ShareholdingAsAPercentageOfTotalNumberOfShares>\n"
        b'  <in-bse-shp:NumberOfSharesEncumberedUnderPledged\n'
        b'      contextRef="ShareholdingOfPromoterAndPromoterGroup_ContextI">'
        b"150000</in-bse-shp:NumberOfSharesEncumberedUnderPledged>\n"
        b'  <in-bse-shp:NumberOfShares\n'
        b'      contextRef="ShareholdingPattern_ContextI">1000000</in-bse-shp:NumberOfShares>\n'
        b"</xbrli:xbrl>"
    )
    parsed_shp = parse_nse_shp_xbrl(shp_xml)
    assert parsed_shp["promoter_shares_held"] == Decimal("500000")
    assert parsed_shp["promoter_shares_pledged"] == Decimal("150000")
    assert parsed_shp["total_issued_shares"] == Decimal("1000000")

    shp_rows = [
        {
            "date": "30-SEP-2026",
            "broadcastDate": "15-OCT-2026 10:59:23",
            "pr_and_prgrp": "50.00",
            "recordId": "201",
            "xbrl": "https://nsearchives.nseindia.in/shp_q3.xml",
        }
    ]
    yesbank_like_pledge_payload = {
        "data": [
            {
                "broadcastDt": "29-Dec-2026 16:31:00",
                "shp": "30-Sep-2026",
                "totPromoterHolding": "0",
                "totPromoterShares": "0",
                "percPromoterHolding": "0.00",
                "percPromoterShares": None,
                "percSharesPledged": "13.2",
                "percTotShares": "0.00",
                "totIssuedShares": "31389067719",
            }
        ]
    }
    obs_yes = build_promoter_pledge_observations(
        "YESBANK",
        [],
        yesbank_like_pledge_payload,
        "raw_ref",
        "1" * 64,
    )
    assert len(obs_yes) == 1
    assert obs_yes[0].pledged_pct_of_promoter_holding is None

    obs_real = build_promoter_pledge_observations(
        "TESTCO",
        shp_rows,
        None,
        "raw_ref",
        "2" * 64,
        xbrl_metrics_by_url={"https://nsearchives.nseindia.in/shp_q3.xml": parsed_shp},
    )
    assert obs_real[0].pledged_pct_of_promoter_holding == Decimal("30.000000")
    assert obs_real[0].pledged_pct_of_total_shares == Decimal("15.000000")

    q1 = PromoterPledgeObservation(
        symbol="TESTCO",
        quarter_end=date(2026, 3, 31),
        filed_at_utc=datetime(2026, 4, 15, 10, 0, tzinfo=UTC),
        source_published_at=datetime(2026, 4, 15, 10, 0, tzinfo=UTC),
        source_provider="nse_india_shp",
        source_record_id="TESTCO:SHP:Q1",
        source_ref="ref_q1",
        payload_sha256="2" * 64,
        promoter_holding_pct=Decimal("50.00"),
        pledged_pct_of_promoter_holding=Decimal("10.00"),
        pledged_pct_of_total_shares=Decimal("5.00"),
    )
    q2_spike = PromoterPledgeObservation(
        symbol="TESTCO",
        quarter_end=date(2026, 6, 30),
        filed_at_utc=datetime(2026, 7, 15, 10, 0, tzinfo=UTC),
        source_published_at=datetime(2026, 7, 15, 10, 0, tzinfo=UTC),
        source_provider="nse_india_shp",
        source_record_id="TESTCO:SHP:Q2",
        source_ref="ref_q2",
        payload_sha256="2" * 64,
        promoter_holding_pct=Decimal("50.00"),
        pledged_pct_of_promoter_holding=Decimal("16.50"),
        pledged_pct_of_total_shares=Decimal("8.25"),
    )

    rule = _rule_by_type(FLAG_IN_PROMOTER_PLEDGE_SPIKE)
    flags = evaluate_promoter_pledge_spikes(
        eid,
        "XNSE",
        [q1, q2_spike, obs_real[0]],
        rule,
        as_of_utc=datetime(2026, 11, 1, tzinfo=UTC),
    )
    assert len(flags) == 2
    assert flags[0].metric_value == Decimal("6.500000")
    assert flags[0].evidence["pledged_pct_of_promoter_holding"] == "16.50"
    assert flags[0].evidence["pledged_pct_of_total_shares"] == "8.25"
    assert flags[1].evidence["triggered_by_total_level"] is True
    assert flags[1].evidence["triggered_by_qoq_spike"] is True

    legacy_dhfl_shp = (
        b'<?xml version="1.0" encoding="UTF-8"?>\n'
        b'<xbrli:xbrl xmlns:xbrli="http://www.xbrl.org/2003/instance"\n'
        b'            xmlns:in-bse-shp="http://www.bseindia.com/xbrl/shp/2018-03-31">\n'
        b'  <in-bse-shp:NumberOfShares contextRef="ShareholdingOfPromoterAndPromoterGroupI">'
        b"123049714</in-bse-shp:NumberOfShares>\n"
        b'  <in-bse-shp:ShareholdingAsAPercentageOfTotalNumberOfShares '
        b'contextRef="ShareholdingOfPromoterAndPromoterGroupI">'
        b"39.21</in-bse-shp:ShareholdingAsAPercentageOfTotalNumberOfShares>\n"
        b'  <in-bse-shp:PledgedOrEncumberedNumberOfShares '
        b'contextRef="ShareholdingOfPromoterAndPromoterGroupI">'
        b"123049714</in-bse-shp:PledgedOrEncumberedNumberOfShares>\n"
        b'  <in-bse-shp:NumberOfShares contextRef="ShareholdingPatternI">'
        b"313823024</in-bse-shp:NumberOfShares>\n"
        b"</xbrli:xbrl>"
    )
    legacy_parsed = parse_nse_shp_xbrl(legacy_dhfl_shp)
    assert legacy_parsed["promoter_shares_held"] == Decimal("123049714")
    assert legacy_parsed["promoter_shares_pledged"] == Decimal("123049714")
    assert legacy_parsed["total_issued_shares"] == Decimal("313823024")
    assert legacy_parsed["promoter_holding_pct"] == Decimal("39.21")

    comp_pledge = build_promoter_pledge_observations(
        "DHFL",
        [
            {
                "date": "30-JUN-2021",
                "broadcastDate": "20-JUL-2021 20:23:52",
                "pr_and_prgrp": "39.21",
                "recordId": "160329",
                "xbrl": "https://nsearchives.nseindia.in/corporate/xbrl/SHP_DHFL.xml",
            }
        ],
        {
            "data": [
                {
                    "broadcastDt": "30-Dec-2026 16:30:00",
                    "compBroadcastDate": "20-07-2021",
                    "shp": "30-Jun-2021",
                    "totPromoterHolding": "123049714",
                    "totPromoterShares": "123049714",
                    "percPromoterHolding": "39.21",
                    "percPromoterShares": "100.00",
                    "percTotShares": "39.21",
                    "totIssuedShares": "313823024",
                }
            ]
        },
        "raw_ref",
        "9" * 64,
        xbrl_metrics_by_url={"https://nsearchives.nseindia.in/corporate/xbrl/SHP_DHFL.xml": legacy_parsed},
    )
    assert len(comp_pledge) == 2
    assert comp_pledge[1].filed_at_utc == datetime(2021, 7, 20, 18, 29, 59, tzinfo=UTC)
    dhfl_flags = evaluate_promoter_pledge_spikes(
        eid,
        "XNSE",
        comp_pledge,
        rule,
        as_of_utc=datetime(2022, 1, 1, tzinfo=UTC),
    )
    assert len(dhfl_flags) == 1
    assert dhfl_flags[0].source_provider == "nse_india_shp"
    assert dhfl_flags[0].evidence["pledged_pct_of_promoter_holding"] == "100.000000"
    assert dhfl_flags[0].evidence["pledged_pct_of_total_shares"] == "39.209906"


def test_sebi_orders_parsing_conservative_matching_and_filtering() -> None:
    yes_id = uuid4()
    titan_id = uuid4()
    entities = [
        (yes_id, "Yes Bank Limited", "YESBANK", "INE528G01019", "XNSE"),
        (titan_id, "Titan Company Limited", "TITAN", "INE280A01028", "XNSE"),
    ]
    pool = [(e[0], e[1], e[2], e[3]) for e in entities]

    assert match_entity_conservatively("Adjudication Order in the matter of Mr. Titan Kumar", pool) is None
    assert match_entity_conservatively("Interim Order in the matter of Yes Bank Limited", pool) == (
        yes_id,
        "Yes Bank Limited",
        "LEGAL_NAME_EXACT",
    )

    sebi_html = (
        "<table>\n"
        "  <tr role='row'><th>Date</th><th>Title</th></tr>\n"
        "  <tr role='row'>\n"
        "    <td>Dec 23, 2026</td>\n"
        '    <td><a href="/enforcement/orders/dec-2026/'
        'adjudication-order-in-the-matter-of-yes-bank-limited_106458.html">'
        "Adjudication Order in the matter of Yes Bank Limited</a></td>\n"
        "  </tr>\n"
        "  <tr role='row'>\n"
        "    <td>Dec 22, 2026</td>\n"
        '    <td><a href="/enforcement/orders/dec-2026/'
        'exemption-order-in-the-matter-of-titan-company-limited_106450.html">'
        "Exemption Order in the matter of Titan Company Limited</a></td>\n"
        "  </tr>\n"
        "</table>"
    )
    html_orders = parse_sebi_listing_html(sebi_html, "raw_html_ref", "3" * 64)
    assert len(html_orders) == 2
    assert html_orders[0].order_id == "SEBI:106458"
    assert html_orders[0].outcome_status == "FINAL_ORDER"
    assert html_orders[1].outcome_status == "DISMISSED"

    rss_xml = b"""<?xml version="1.0" encoding="UTF-8"?>
    <rss version="2.0"><channel>
      <item>
        <title>Ex-Parte Interim Order in the matter of Titan Company Limited</title>
        <link>https://www.sebi.gov.in/enforcement/orders/dec-2026/interim-titan_106999.html</link>
        <pubDate>24 Dec, 2026 +0530</pubDate>
      </item>
    </channel></rss>"""
    rss_orders = parse_sebi_rss_xml(rss_xml, "raw_rss_ref", "4" * 64)
    assert len(rss_orders) == 1
    assert rss_orders[0].outcome_status == "INTERIM_DIRECTION"

    gst_filing = _make_filing(
        titan_id,
        "Action(s) taken or orders passed",
        "Receipt of GST Demand Order under CGST Act",
        datetime(2026, 12, 20, 12, 0, tzinfo=UTC),
        source_record_id="TITAN:GST_1",
        source_url="https://nsearchives.nseindia.in/corporate/TITAN_STX_order.pdf",
    )
    sebi_exchange_filing = _make_filing(
        yes_id,
        "Action(s) taken or orders passed",
        "Disclosure of Adjudication Order passed by SEBI Adjudicating Officer",
        datetime(2026, 12, 20, 12, 0, tzinfo=UTC),
        source_record_id="YESBANK:SEBI_EX_1",
    )
    routine_reg30_filing = _make_filing(
        titan_id,
        "Company Update",
        "Disclosure under Regulation 30 of SEBI (Listing Obligations and Disclosure Requirements) Regulations, 2015",
        datetime(2026, 12, 20, 12, 0, tzinfo=UTC),
        source_record_id="TITAN:REG30_ROUTINE",
    )

    rule = _rule_by_type(FLAG_IN_SEBI_ORDER)
    flags = evaluate_sebi_orders_and_announcements(
        entities,
        [*html_orders, *rss_orders],
        [gst_filing, sebi_exchange_filing, routine_reg30_filing],
        rule,
        as_of_utc=datetime(2026, 12, 30, 0, 0, tzinfo=UTC),
    )
    rec_ids = {f.source_record_id for f in flags}
    assert "SEBI:106458" in rec_ids
    assert "SEBI:106999" in rec_ids
    assert "YESBANK:SEBI_EX_1" in rec_ids
    assert "SEBI:106450" not in rec_ids
    assert "TITAN:GST_1" not in rec_ids
    assert "TITAN:REG30_ROUTINE" not in rec_ids


@pytest.mark.integration
def test_india_step1_db_persistence_and_as_of_query(tmp_path: Path) -> None:
    test_url = get_settings().test_database_url
    assert test_url is not None
    engine = get_engine(test_url)

    eid = uuid4()
    src_rec_id = f"IN_STEP1_ITEST_{uuid4().hex[:10]}"
    store = RawPayloadStore(tmp_path)
    raw_ref, sha = store.save_json("nse_india", "auditor_test", {"event": "resignation"})

    pub_utc = datetime(2025, 8, 12, 12, 0, tzinfo=UTC)
    mapped = map_to_next_exec_session("XNSE", pub_utc)
    t_run1 = datetime(2025, 8, 13, 6, 0, tzinfo=UTC)
    t_run2 = datetime(2025, 8, 14, 6, 0, tzinfo=UTC)

    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO entities (entity_id, entity_type, primary_country, legal_name, country, "
                "status, source_provider, source_record_id, raw_payload_ref, processing_version) "
                "VALUES (:eid, 'EQUITY', 'IN', 'India Step1 Test Ltd', 'IN', "
                "'ACTIVE', 'test_in_prov', :src, :ref, 'v1')"
            ),
            {"eid": str(eid), "src": f"ent_{src_rec_id}", "ref": raw_ref},
        )
        conn.execute(
            text(
                "INSERT INTO filings (filing_id, entity_id, market, exchange, filing_type, headline, "
                "source_published_at, source_timezone, published_at_utc, next_exec_session_open_utc, "
                "next_exec_session_date, source_provider, source_record_id, source_url, "
                "raw_payload_reference, payload_sha256, processing_version, ingestion_status) "
                "VALUES (:fid, :eid, 'IN', 'XNSE', 'Change in Auditors', "
                "'Resignation of Statutory Auditor M/s Test & Co LLP w.e.f. 12-Aug-2025 due to audit scope.', "
                ":src_pub, 'Asia/Kolkata', :pub, :nxt_open, :nxt_date, 'nse_india', :src_rec, "
                "'https://nsearchives.nseindia.in/test.pdf', :raw_ref, :sha, 'v1', 'VERIFIED')"
            ),
            {
                "fid": str(uuid4()),
                "eid": str(eid),
                "src_pub": pub_utc.replace(tzinfo=None),
                "pub": pub_utc.replace(tzinfo=None),
                "nxt_open": mapped.next_exec_session_open_utc.replace(tzinfo=None),
                "nxt_date": mapped.next_exec_session_date,
                "src_rec": src_rec_id,
                "raw_ref": raw_ref,
                "sha": sha,
            },
        )

    try:
        with session_scope(test_url) as session:
            report = run_india_step1_detection(
                session,
                as_of_utc=datetime(2025, 8, 20, 0, 0, tzinfo=UTC),
                payload_store=store,
                include_live_feeds=False,
                persist=False,
            )
            matched_flags = [f for f in report.flags if f.entity_id == eid]
            assert len(matched_flags) == 1
            assert matched_flags[0].flag_type == FLAG_IN_AUDITOR_RESIGNATION
            assert matched_flags[0].flag_status == "ACTIVE"

            sync_step1_rule_versions(session, get_step1_india_rules())
            upsert_step1_forensic_flags(session, matched_flags, verified_at_utc=t_run1)

        with session_scope(test_url) as session:
            before_open = query_step1_flags_as_of(
                session,
                entity_id=eid,
                as_of_utc=mapped.next_exec_session_open_utc - timedelta(seconds=1),
            )
            assert before_open == []

            at_open = query_step1_flags_as_of(
                session,
                entity_id=eid,
                as_of_utc=mapped.next_exec_session_open_utc,
            )
            assert len(at_open) == 1
            assert ensure_utc(at_open[0].first_detected_at) == t_run1
            assert ensure_utc(at_open[0].last_verified_at) == t_run1

            upsert_step1_forensic_flags(session, matched_flags, verified_at_utc=t_run2)

        with session_scope(test_url) as session:
            after_rerun = query_step1_flags_as_of(
                session,
                entity_id=eid,
                as_of_utc=mapped.next_exec_session_open_utc,
            )
            assert len(after_rerun) == 1
            assert ensure_utc(after_rerun[0].first_detected_at) == t_run1
            assert ensure_utc(after_rerun[0].last_verified_at) == t_run2
    finally:
        with engine.begin() as conn:
            conn.execute(text("DELETE FROM forensic_flags WHERE entity_id = :eid"), {"eid": str(eid)})
            conn.execute(text("DELETE FROM filings WHERE entity_id = :eid"), {"eid": str(eid)})
            conn.execute(text("DELETE FROM entities WHERE entity_id = :eid"), {"eid": str(eid)})
