import json
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.exc import OperationalError

from forensics.models import Step1ForensicFlag
from forensics.rule_engine import (
    get_default_registry,
    query_step1_flags_as_of,
    sync_step1_rule_versions,
    upsert_step1_forensic_flags,
)
from forensics.us_detectors import (
    FLAG_US_ACCOUNTING_RESTATEMENT,
    FLAG_US_AUDITOR_RESIGNATION,
    FLAG_US_FORM4_CLUSTER_SELL,
    FLAG_US_SBC_DILUTION,
    UsEntityContext,
    UsFilingRecord,
    UsForensicDetector,
    build_raw_form4_xml_url,
    detect_us_accounting_restatement,
    detect_us_auditor_resignation,
    detect_us_form4_cluster_selling,
    detect_us_sbc_dilution,
    strip_sec_xsl_from_url,
)
from pit_research.config import get_settings
from pit_research.db.engine import get_engine, session_scope
from pit_research.ingestion.base import RawPayloadStore


def _make_us_filing(
    *,
    entity_id: object | None = None,
    cik: str = "0000320193",
    exchange: str = "XNAS",
    ticker: str = "TESTUS",
    filing_type: str,
    accession_number: str,
    filed_at_utc: datetime,
    next_exec_open_utc: datetime,
    reporting_period_end: date | None = None,
    primary_document: str | None = "doc.htm",
    items: str | list[str] = "",
    tmp_store: RawPayloadStore,
    extra_meta: dict[str, object] | None = None,
) -> UsFilingRecord:
    raw_ref, sha = tmp_store.save_json(
        "sec_edgar",
        "test_filing_stub",
        {"accession_number": accession_number, "filing_type": filing_type},
    )
    meta: dict[str, object] = {
        "cik": cik,
        "form": filing_type,
        "items": items,
        "primary_document": primary_document,
    }
    if extra_meta:
        meta.update(extra_meta)
    cik_num = str(int(cik))
    acc_clean = accession_number.replace("-", "")
    source_url = (
        f"https://www.sec.gov/Archives/edgar/data/{cik_num}/{acc_clean}/{primary_document}"
        if primary_document
        else None
    )
    return UsFilingRecord(
        entity_id=entity_id if isinstance(entity_id, type(uuid4())) else uuid4(),
        filing_id=None,
        cik=cik,
        exchange=exchange,
        ticker=ticker,
        filing_type=filing_type,
        accession_number=accession_number,
        headline=f"SEC Form {filing_type}",
        reporting_period_end=reporting_period_end,
        source_published_at=filed_at_utc,
        source_timezone="America/New_York",
        filed_at_utc=filed_at_utc,
        next_exec_session_open_utc=next_exec_open_utc,
        source_provider="sec_edgar",
        source_record_id=accession_number,
        source_url=source_url,
        raw_payload_reference=raw_ref,
        payload_sha256=sha,
        retrieved_at_utc=filed_at_utc,
        document_metadata=meta,
    )


def _form4_xml(
    *,
    issuer_cik: str = "0000320193",
    doc_type: str = "4",
    date_of_orig: str | None = None,
    owner_cik: str = "0001000001",
    owner_name: str = "Doe Jane",
    is_director: str = "0",
    is_officer: str = "1",
    is_ten_pct: str = "0",
    officer_title: str = "CFO",
    aff_10b5_1: str = "0",
    tx_date: str = "2025-03-05",
    tx_code: str = "S",
    shares: str = "10000",
    price: str = "125.50",
    acq_disp: str = "D",
) -> bytes:
    orig_tag = f"<dateOfOriginalSubmission>{date_of_orig}</dateOfOriginalSubmission>" if date_of_orig else ""
    xml = f"""<?xml version="1.0"?>
<ownershipDocument>
  <schemaVersion>X0609</schemaVersion>
  <documentType>{doc_type}</documentType>
  <periodOfReport>{tx_date}</periodOfReport>
  {orig_tag}
  <issuer>
    <issuerCik>{issuer_cik}</issuerCik>
    <issuerName>Test Corp</issuerName>
    <issuerTradingSymbol>TEST</issuerTradingSymbol>
  </issuer>
  <reportingOwner>
    <reportingOwnerId>
      <rptOwnerCik>{owner_cik}</rptOwnerCik>
      <rptOwnerName>{owner_name}</rptOwnerName>
    </reportingOwnerId>
    <reportingOwnerRelationship>
      <isDirector>{is_director}</isDirector>
      <isOfficer>{is_officer}</isOfficer>
      <isTenPercentOwner>{is_ten_pct}</isTenPercentOwner>
      <isOther>0</isOther>
      <officerTitle>{officer_title}</officerTitle>
    </reportingOwnerRelationship>
  </reportingOwner>
  <aff10b5One>{aff_10b5_1}</aff10b5One>
  <nonDerivativeTable>
    <nonDerivativeTransaction>
      <securityTitle><value>Common Stock</value></securityTitle>
      <transactionDate><value>{tx_date}</value></transactionDate>
      <transactionCoding>
        <transactionFormType>4</transactionFormType>
        <transactionCode>{tx_code}</transactionCode>
        <equitySwapInvolved>0</equitySwapInvolved>
      </transactionCoding>
      <transactionAmounts>
        <transactionShares><value>{shares}</value></transactionShares>
        <transactionPricePerShare><value>{price}</value></transactionPricePerShare>
        <transactionAcquiredDisposedCode><value>{acq_disp}</value></transactionAcquiredDisposedCode>
      </transactionAmounts>
    </nonDerivativeTransaction>
  </nonDerivativeTable>
</ownershipDocument>"""
    return xml.encode("utf-8")


def test_auditor_401_classification_routine_dismissal_vs_adverse(tmp_path: Path) -> None:
    store = RawPayloadStore(tmp_path)
    eid = uuid4()
    as_of = datetime(2026, 1, 10, 0, 0, tzinfo=UTC)

    routine_filing = _make_us_filing(
        entity_id=eid,
        filing_type="8-K",
        accession_number="0001181431-09-012161",
        filed_at_utc=datetime(2025, 2, 27, 21, 30, tzinfo=UTC),
        next_exec_open_utc=datetime(2025, 2, 28, 14, 30, tzinfo=UTC),
        items="4.01",
        tmp_store=store,
    )
    resign_filing = _make_us_filing(
        entity_id=eid,
        filing_type="8-K",
        accession_number="0001193125-25-100001",
        filed_at_utc=datetime(2025, 4, 10, 20, 15, tzinfo=UTC),
        next_exec_open_utc=datetime(2025, 4, 11, 13, 30, tzinfo=UTC),
        items="4.01",
        tmp_store=store,
    )
    disagree_dismissal = _make_us_filing(
        entity_id=eid,
        filing_type="8-K/A",
        accession_number="0001193125-25-200002",
        filed_at_utc=datetime(2025, 5, 15, 20, 15, tzinfo=UTC),
        next_exec_open_utc=datetime(2025, 5, 16, 13, 30, tzinfo=UTC),
        items="4.01",
        tmp_store=store,
    )
    declined_filing = _make_us_filing(
        entity_id=eid,
        filing_type="8-K",
        accession_number="0001193125-25-300003",
        filed_at_utc=datetime(2025, 6, 10, 20, 15, tzinfo=UTC),
        next_exec_open_utc=datetime(2025, 6, 11, 13, 30, tzinfo=UTC),
        items="4.01",
        tmp_store=store,
    )

    html_docs: dict[str, str] = {
        routine_filing.accession_number: """
            <html><body>
            <p>Item 4.01. Changes in Registrant's Certifying Accountant.</p>
            <p>On February 26, 2025, the Audit Committee engaged Ernst &amp; Young LLP and dismissed KPMG LLP.
            KPMG LLP did not resign and did not decline to stand for re-election.
            During the two fiscal years ended September 28, 2024, there were no disagreements with KPMG LLP
            on any matter of accounting principles or practices, and there were no "reportable events"
            as defined in Item 304(a)(1)(v) of Regulation S-K.</p>
            </body></html>
        """,
        resign_filing.accession_number: """
            <html><body>
            <p>Item 4.01. Changes in Registrant's Certifying Accountant.</p>
            <p>On April 8, 2025, BDO USA, P.C. resigned as the Company's independent registered public accounting firm.
            There were no disagreements with BDO USA, P.C. on any matter of accounting principles, and there were
            no reportable events.</p>
            </body></html>
        """,
        disagree_dismissal.accession_number: """
            <html><body>
            <p>Item 4.01. Changes in Registrant's Certifying Accountant.</p>
            <p>On May 12, 2025, the Company dismissed Deloitte &amp; Touche LLP. During the fiscal year,
            the Company had a disagreement with Deloitte &amp; Touche LLP regarding revenue recognition,
            and identified a material weakness in internal control over financial reporting.</p>
            </body></html>
        """,
        declined_filing.accession_number: """
            <html><body>
            <p>Item 4.01. Changes in Registrant's Certifying Accountant.</p>
            <p>Grant Thornton LLP declined to stand for re-election as the Company's independent registered
            public accounting firm for fiscal 2026. There were no disagreements.</p>
            </body></html>
        """,
    }

    flags = detect_us_auditor_resignation(
        [routine_filing, resign_filing, declined_filing, disagree_dismissal],
        as_of_utc=as_of,
        html_documents=html_docs,
    )
    by_acc = {f.source_record_id: f for f in flags}
    assert len(by_acc) == 4

    f_routine = by_acc[routine_filing.accession_number]
    assert f_routine.flag_type == FLAG_US_AUDITOR_RESIGNATION
    assert f_routine.flag_status == "CLEARED"
    assert f_routine.severity_level == "LOW"
    assert f_routine.evidence["details"]["classification"] == "DISMISSAL"
    assert f_routine.evidence["details"]["disagreement_indicator"] is False
    assert f_routine.evidence["details"]["reportable_events"] == []
    assert "KPMG LLP" in str(f_routine.evidence["details"]["former_auditor"])
    assert "Ernst & Young LLP" in str(f_routine.evidence["details"]["new_auditor"])

    f_resign = by_acc[resign_filing.accession_number]
    assert f_resign.flag_status == "ACTIVE"
    assert f_resign.severity_level == "HIGH"
    assert f_resign.evidence["details"]["classification"] == "RESIGNATION"
    assert "BDO USA" in str(f_resign.evidence["details"]["auditor_identity"])

    f_disagree = by_acc[disagree_dismissal.accession_number]
    assert f_disagree.flag_status == "ACTIVE"
    assert f_disagree.severity_level == "CRITICAL"
    assert f_disagree.evidence["details"]["disagreement_indicator"] is True
    assert "material_weakness" in f_disagree.evidence["details"]["reportable_events"]

    f_declined = by_acc[declined_filing.accession_number]
    assert f_declined.flag_status == "ACTIVE"
    assert f_declined.severity_level == "HIGH"
    assert f_declined.evidence["details"]["classification"] == "DECLINED_REAPPOINTMENT"


def test_accounting_restatement_taxonomy_and_original_amendment_links(tmp_path: Path) -> None:
    store = RawPayloadStore(tmp_path)
    eid = uuid4()
    as_of = datetime(2026, 1, 10, 0, 0, tzinfo=UTC)

    orig_10k = _make_us_filing(
        entity_id=eid,
        filing_type="10-K",
        accession_number="0000886158-21-000010",
        filed_at_utc=datetime(2021, 4, 22, 20, 0, tzinfo=UTC),
        next_exec_open_utc=datetime(2021, 4, 23, 13, 30, tzinfo=UTC),
        reporting_period_end=date(2021, 2, 27),
        primary_document="orig10k.htm",
        tmp_store=store,
    )
    non_restate_10ka = _make_us_filing(
        entity_id=eid,
        filing_type="10-K/A",
        accession_number="0000886158-21-000018",
        filed_at_utc=datetime(2021, 4, 26, 23, 7, tzinfo=UTC),
        next_exec_open_utc=datetime(2021, 4, 27, 13, 30, tzinfo=UTC),
        reporting_period_end=date(2021, 2, 27),
        primary_document="amend10k_typo.htm",
        tmp_store=store,
    )
    restate_10ka = _make_us_filing(
        entity_id=eid,
        filing_type="10-K/A",
        accession_number="0000886158-22-000099",
        filed_at_utc=datetime(2022, 5, 10, 21, 0, tzinfo=UTC),
        next_exec_open_utc=datetime(2022, 5, 11, 13, 30, tzinfo=UTC),
        reporting_period_end=date(2021, 2, 27),
        primary_document="restate10ka.htm",
        tmp_store=store,
    )
    correction_10qa = _make_us_filing(
        entity_id=eid,
        filing_type="10-Q/A",
        accession_number="0000886158-22-000105",
        filed_at_utc=datetime(2022, 8, 12, 21, 0, tzinfo=UTC),
        next_exec_open_utc=datetime(2022, 8, 15, 13, 30, tzinfo=UTC),
        reporting_period_end=date(2022, 5, 28),
        primary_document="corr10qa.htm",
        tmp_store=store,
    )
    item_402_8k = _make_us_filing(
        entity_id=eid,
        filing_type="8-K",
        accession_number="0001104659-23-010402",
        filed_at_utc=datetime(2023, 3, 2, 21, 30, tzinfo=UTC),
        next_exec_open_utc=datetime(2023, 3, 3, 14, 30, tzinfo=UTC),
        items="2.02,4.02,9.01",
        primary_document="form8k_402.htm",
        tmp_store=store,
    )

    html_docs: dict[str, str] = {
        non_restate_10ka.accession_number: """
            <html><body>
            <h3>EXPLANATORY NOTE</h3>
            <p>The Registrant is filing this Amendment No. 1 to Form 10-K to correct an error on the cover page
            of the Original Form 10-K. No changes are hereby made to the Registrant's financial statements.</p>
            </body></html>
        """,
        restate_10ka.accession_number: """
            <html><body>
            <h3>EXPLANATORY NOTE</h3>
            <p>This Amendment No. 2 on Form 10-K/A effects the restatement of previously issued consolidated
            financial statements as of and for the year ended February 27, 2021, which should no longer
            be relied upon.</p>
            </body></html>
        """,
        correction_10qa.accession_number: """
            <html><body>
            <h3>EXPLANATORY NOTE</h3>
            <p>The Company is filing this Form 10-Q/A to record an immaterial revision of previously issued
            financial footnotes for an out-of-period adjustment.</p>
            </body></html>
        """,
        item_402_8k.accession_number: """
            <html><body>
            <p>Item 4.02(a) Non-Reliance on Previously Issued Financial Statements or a Related Audit Report.</p>
            <p>On March 1, 2023, the Audit Committee concluded prior financial statements should
            no longer be relied upon.</p>
            </body></html>
        """,
    }

    flags = detect_us_accounting_restatement(
        [orig_10k, non_restate_10ka, restate_10ka, correction_10qa, item_402_8k],
        as_of_utc=as_of,
        html_documents=html_docs,
    )
    by_acc = {f.source_record_id: f for f in flags}
    assert set(by_acc.keys()) == {
        non_restate_10ka.accession_number,
        restate_10ka.accession_number,
        correction_10qa.accession_number,
        item_402_8k.accession_number,
    }

    f_typo = by_acc[non_restate_10ka.accession_number]
    assert f_typo.flag_type == FLAG_US_ACCOUNTING_RESTATEMENT
    assert f_typo.flag_status == "CLEARED"
    assert f_typo.severity_level == "LOW"
    assert f_typo.evidence["details"]["classification"] == "NON_RESTATEMENT_AMENDMENT"
    assert f_typo.evidence["details"]["original_filing_accession"] == orig_10k.accession_number
    assert f_typo.evidence["details"]["original_filing_url"] == orig_10k.source_url
    assert f_typo.evidence["details"]["amended_filing_accession"] == non_restate_10ka.accession_number

    f_restate = by_acc[restate_10ka.accession_number]
    assert f_restate.flag_status == "ACTIVE"
    assert f_restate.severity_level == "HIGH"
    assert f_restate.evidence["details"]["classification"] == "RESTATEMENT_ANNOUNCEMENT"
    assert f_restate.evidence["details"]["original_filing_accession"] == orig_10k.accession_number

    f_corr = by_acc[correction_10qa.accession_number]
    assert f_corr.flag_status == "ACTIVE"
    assert f_corr.severity_level == "MEDIUM"
    assert f_corr.evidence["details"]["classification"] == "ACCOUNTING_CORRECTION"

    f_402 = by_acc[item_402_8k.accession_number]
    assert f_402.flag_status == "ACTIVE"
    assert f_402.severity_level == "CRITICAL"
    assert f_402.evidence["details"]["classification"] == "NON_RELIANCE_4_02"
    assert f_402.evidence["details"]["subsection"] == "4.02(a)"


def test_form4_xml_filtering_14d_window_and_max_filed_anchor(tmp_path: Path) -> None:
    store = RawPayloadStore(tmp_path)
    eid = uuid4()
    cik = "0001045810"

    assert (
        strip_sec_xsl_from_url(
            "https://www.sec.gov/Archives/edgar/data/1045810/000121988826000004/xslF345X06/wk-form4.xml"
        )
        == "https://www.sec.gov/Archives/edgar/data/1045810/000121988826000004/wk-form4.xml"
    )

    f_ins1 = _make_us_filing(
        entity_id=eid,
        cik=cik,
        filing_type="4",
        accession_number="0001-25-000001",
        filed_at_utc=datetime(2025, 3, 3, 21, 10, tzinfo=UTC),
        next_exec_open_utc=datetime(2025, 3, 4, 14, 30, tzinfo=UTC),
        primary_document="xslF345X06/f1.xml",
        tmp_store=store,
    )
    f_ins1_dup = _make_us_filing(
        entity_id=eid,
        cik=cik,
        filing_type="4",
        accession_number="0001-25-000002",
        filed_at_utc=datetime(2025, 3, 4, 21, 10, tzinfo=UTC),
        next_exec_open_utc=datetime(2025, 3, 5, 14, 30, tzinfo=UTC),
        primary_document="xslF345X06/f1b.xml",
        tmp_store=store,
    )
    f_10b5 = _make_us_filing(
        entity_id=eid,
        cik=cik,
        filing_type="4",
        accession_number="0001-25-000003",
        filed_at_utc=datetime(2025, 3, 5, 21, 10, tzinfo=UTC),
        next_exec_open_utc=datetime(2025, 3, 6, 14, 30, tzinfo=UTC),
        primary_document="xslF345X06/f2_10b5.xml",
        tmp_store=store,
    )
    f_tax_f = _make_us_filing(
        entity_id=eid,
        cik=cik,
        filing_type="4",
        accession_number="0001-25-000004",
        filed_at_utc=datetime(2025, 3, 6, 21, 10, tzinfo=UTC),
        next_exec_open_utc=datetime(2025, 3, 7, 14, 30, tzinfo=UTC),
        primary_document="xslF345X06/f3_tax.xml",
        tmp_store=store,
    )
    f_gift_g = _make_us_filing(
        entity_id=eid,
        cik=cik,
        filing_type="4",
        accession_number="0001-25-000005",
        filed_at_utc=datetime(2025, 3, 6, 22, 0, tzinfo=UTC),
        next_exec_open_utc=datetime(2025, 3, 7, 14, 30, tzinfo=UTC),
        primary_document="xslF345X06/f4_gift.xml",
        tmp_store=store,
    )
    f_ex_m = _make_us_filing(
        entity_id=eid,
        cik=cik,
        filing_type="4",
        accession_number="0001-25-000006",
        filed_at_utc=datetime(2025, 3, 6, 22, 5, tzinfo=UTC),
        next_exec_open_utc=datetime(2025, 3, 7, 14, 30, tzinfo=UTC),
        primary_document="xslF345X06/f5_ex.xml",
        tmp_store=store,
    )
    f_ins2 = _make_us_filing(
        entity_id=eid,
        cik=cik,
        filing_type="4",
        accession_number="0001-25-000007",
        filed_at_utc=datetime(2025, 3, 7, 21, 10, tzinfo=UTC),
        next_exec_open_utc=datetime(2025, 3, 10, 13, 30, tzinfo=UTC),
        primary_document="xslF345X06/f6.xml",
        tmp_store=store,
    )
    f_ins3_superseded = _make_us_filing(
        entity_id=eid,
        cik=cik,
        filing_type="4",
        accession_number="0001-25-000008",
        filed_at_utc=datetime(2025, 3, 10, 20, 0, tzinfo=UTC),
        next_exec_open_utc=datetime(2025, 3, 11, 13, 30, tzinfo=UTC),
        primary_document="xslF345X06/f7.xml",
        tmp_store=store,
    )
    f_ins3_amend = _make_us_filing(
        entity_id=eid,
        cik=cik,
        filing_type="4/A",
        accession_number="0001-25-000009",
        filed_at_utc=datetime(2025, 3, 11, 20, 0, tzinfo=UTC),
        next_exec_open_utc=datetime(2025, 3, 12, 13, 30, tzinfo=UTC),
        primary_document="xslF345X06/f7a.xml",
        tmp_store=store,
    )
    f_ins4_late = _make_us_filing(
        entity_id=eid,
        cik=cik,
        filing_type="4",
        accession_number="0001-25-000010",
        filed_at_utc=datetime(2025, 3, 14, 21, 30, tzinfo=UTC),
        next_exec_open_utc=datetime(2025, 3, 17, 13, 30, tzinfo=UTC),
        primary_document="xslF345X06/f8.xml",
        tmp_store=store,
    )

    assert build_raw_form4_xml_url(f_ins1) == (
        "https://www.sec.gov/Archives/edgar/data/1045810/000125000001/f1.xml"
    )

    xml_docs: dict[str, bytes] = {
        f_ins1.accession_number: _form4_xml(
            issuer_cik=cik, owner_cik="0009000001", owner_name="Alice CEO", tx_date="2025-03-01", tx_code="S"
        ),
        f_ins1_dup.accession_number: _form4_xml(
            issuer_cik=cik, owner_cik="0009000001", owner_name="Alice CEO", tx_date="2025-03-02", tx_code="S"
        ),
        f_10b5.accession_number: _form4_xml(
            issuer_cik=cik,
            owner_cik="0009000002",
            owner_name="Bob Plan",
            aff_10b5_1="1",
            tx_date="2025-03-03",
            tx_code="S",
        ),
        f_tax_f.accession_number: _form4_xml(
            issuer_cik=cik, owner_cik="0009000003", owner_name="Carl Tax", tx_date="2025-03-04", tx_code="F"
        ),
        f_gift_g.accession_number: _form4_xml(
            issuer_cik=cik, owner_cik="0009000004", owner_name="Dan Gift", tx_date="2025-03-04", tx_code="G"
        ),
        f_ex_m.accession_number: _form4_xml(
            issuer_cik=cik, owner_cik="0009000005", owner_name="Eve Opt", tx_date="2025-03-04", tx_code="M"
        ),
        f_ins2.accession_number: _form4_xml(
            issuer_cik=cik,
            owner_cik="0009000006",
            owner_name="Frank CFO",
            is_officer="1",
            tx_date="2025-03-05",
            tx_code="S",
        ),
        f_ins3_superseded.accession_number: _form4_xml(
            issuer_cik=cik,
            owner_cik="0009000007",
            owner_name="Grace Dir",
            is_director="1",
            is_officer="0",
            tx_date="2025-03-08",
            tx_code="S",
        ),
        f_ins3_amend.accession_number: _form4_xml(
            issuer_cik=cik,
            doc_type="4/A",
            date_of_orig="2025-03-10",
            owner_cik="0009000007",
            owner_name="Grace Dir",
            is_director="1",
            is_officer="0",
            tx_date="2025-03-08",
            tx_code="F",
        ),
        f_ins4_late.accession_number: _form4_xml(
            issuer_cik=cik,
            owner_cik="0009000008",
            owner_name="Hank 10Pct",
            is_officer="0",
            is_ten_pct="1",
            tx_date="2025-03-10",
            tx_code="S",
        ),
    }

    all_filings = [
        f_ins1,
        f_ins1_dup,
        f_10b5,
        f_tax_f,
        f_gift_g,
        f_ex_m,
        f_ins2,
        f_ins3_superseded,
        f_ins3_amend,
        f_ins4_late,
    ]

    before_third_filed = detect_us_form4_cluster_selling(
        all_filings,
        as_of_utc=datetime(2025, 3, 12, 0, 0, tzinfo=UTC),
        xml_documents=xml_docs,
    )
    assert before_third_filed == []

    after_third_filed = detect_us_form4_cluster_selling(
        all_filings,
        as_of_utc=datetime(2025, 3, 15, 0, 0, tzinfo=UTC),
        xml_documents=xml_docs,
    )
    assert len(after_third_filed) == 1
    flag = after_third_filed[0]
    assert flag.flag_type == FLAG_US_FORM4_CLUSTER_SELL
    assert flag.flag_status == "ACTIVE"
    assert flag.metric_value == Decimal("3.000000")
    assert flag.threshold_value == Decimal("3.000000")
    assert flag.filed_at_utc == f_ins4_late.filed_at_utc
    assert flag.next_exec_session_open_utc == datetime(2025, 3, 17, 13, 30, tzinfo=UTC)
    assert flag.next_exec_session_open_utc >= flag.filed_at_utc

    excluded = flag.evidence["details"]["excluded_counts"]
    assert excluded["10b5_1"] == 1
    assert excluded["F"] == 2
    assert excluded["G"] == 1
    assert excluded["M_C"] == 1
    assert excluded["superseded"] == 1

    far_apart_sales = [f_ins1, f_ins2, f_ins4_late]
    xml_far = dict(xml_docs)
    xml_far[f_ins4_late.accession_number] = _form4_xml(
        issuer_cik=cik,
        owner_cik="0009000008",
        owner_name="Hank 10Pct",
        is_officer="0",
        is_ten_pct="1",
        tx_date="2025-03-17",
        tx_code="S",
    )
    assert (
        detect_us_form4_cluster_selling(
            far_apart_sales,
            as_of_utc=datetime(2025, 3, 20, 0, 0, tzinfo=UTC),
            xml_documents=xml_far,
        )
        == []
    )


def test_sbc_dilution_filed_date_anchoring_and_edge_cases(tmp_path: Path) -> None:
    store = RawPayloadStore(tmp_path)
    eid = uuid4()
    cik = "0001045810"
    raw_ref, sha = store.save_json("sec_edgar", "companyfacts_test", {"cik": cik})

    companyfacts: dict[str, Any] = {
        "cik": 1045810,
        "facts": {
            "us-gaap": {
                "ShareBasedCompensation": {
                    "units": {
                        "USD": [
                            {
                                "start": "2022-01-01",
                                "end": "2022-12-31",
                                "val": 100000000,
                                "accn": "0001-23-000001",
                                "fy": 2022,
                                "fp": "FY",
                                "form": "10-K",
                                "filed": "2023-02-20",
                            },
                            {
                                "start": "2023-01-01",
                                "end": "2023-12-31",
                                "val": 400000000,
                                "accn": "0001-24-000001",
                                "fy": 2023,
                                "fp": "FY",
                                "form": "10-K",
                                "filed": "2024-02-20",
                            },
                            {
                                "start": "2024-01-01",
                                "end": "2024-12-31",
                                "val": 500000000,
                                "accn": "0001-25-000001",
                                "fy": 2024,
                                "fp": "FY",
                                "form": "10-K",
                                "filed": "2025-02-20",
                            },
                        ]
                    }
                },
                "NetCashProvidedByUsedInOperatingActivities": {
                    "units": {
                        "USD": [
                            {
                                "start": "2022-01-01",
                                "end": "2022-12-31",
                                "val": 1000000000,
                                "accn": "0001-23-000001",
                                "fy": 2022,
                                "fp": "FY",
                                "form": "10-K",
                                "filed": "2023-02-20",
                            },
                            {
                                "start": "2023-01-01",
                                "end": "2023-12-31",
                                "val": 1000000000,
                                "accn": "0001-24-000001",
                                "fy": 2023,
                                "fp": "FY",
                                "form": "10-K",
                                "filed": "2024-02-20",
                            },
                            {
                                "start": "2024-01-01",
                                "end": "2024-12-31",
                                "val": -200000000,
                                "accn": "0001-25-000001",
                                "fy": 2024,
                                "fp": "FY",
                                "form": "10-K",
                                "filed": "2025-02-20",
                            },
                        ]
                    }
                },
                "WeightedAverageNumberOfDilutedSharesOutstanding": {
                    "units": {
                        "shares": [
                            {
                                "start": "2021-01-01",
                                "end": "2021-12-31",
                                "val": 100000000,
                                "accn": "0001-22-000001",
                                "fy": 2021,
                                "fp": "FY",
                                "form": "10-K",
                                "filed": "2022-02-20",
                            },
                            {
                                "start": "2022-01-01",
                                "end": "2022-12-31",
                                "val": 102000000,
                                "accn": "0001-23-000001",
                                "fy": 2022,
                                "fp": "FY",
                                "form": "10-K",
                                "filed": "2023-02-20",
                            },
                            {
                                "start": "2023-01-01",
                                "end": "2023-12-31",
                                "val": 110000000,
                                "accn": "0001-24-000001",
                                "fy": 2023,
                                "fp": "FY",
                                "form": "10-K",
                                "filed": "2024-02-20",
                            },
                            {
                                "start": "2024-01-01",
                                "end": "2024-12-31",
                                "val": 112000000,
                                "accn": "0001-25-000001",
                                "fy": 2024,
                                "fp": "FY",
                                "form": "10-K",
                                "filed": "2025-02-20",
                            },
                        ]
                    }
                },
            }
        },
    }

    flags_early = detect_us_sbc_dilution(
        entity_id=eid,
        cik=cik,
        exchange="XNAS",
        companyfacts_payload=companyfacts,
        as_of_utc=datetime(2024, 1, 15, 0, 0, tzinfo=UTC),
        raw_payload_reference=raw_ref,
        payload_sha256=sha,
    )
    assert len(flags_early) == 1
    assert flags_early[0].reporting_period_end == date(2022, 12, 31)
    assert flags_early[0].flag_status == "CLEARED"
    assert flags_early[0].metric_value == Decimal("0.100000")

    flags_full = detect_us_sbc_dilution(
        entity_id=eid,
        cik=cik,
        exchange="XNAS",
        companyfacts_payload=companyfacts,
        as_of_utc=datetime(2025, 3, 1, 0, 0, tzinfo=UTC),
        raw_payload_reference=raw_ref,
        payload_sha256=sha,
    )
    by_end = {f.reporting_period_end: f for f in flags_full}
    assert len(by_end) == 3

    f_2023 = by_end[date(2023, 12, 31)]
    assert f_2023.flag_status == "ACTIVE"
    assert f_2023.severity_level == "HIGH"
    assert f_2023.metric_value == Decimal("0.400000")
    assert f_2023.filed_at_utc.date() == date(2024, 2, 20)
    assert f_2023.next_exec_session_open_utc > f_2023.filed_at_utc

    f_2024 = by_end[date(2024, 12, 31)]
    assert f_2024.flag_status == "ACTIVE"
    assert f_2024.evidence["details"]["ocf_status"] == "NEGATIVE_OCF"
    assert f_2024.evidence["details"]["sbc_to_ocf"] is None

    zero_ocf_payload = json.loads(json.dumps(companyfacts))
    zero_ocf_payload["facts"]["us-gaap"]["NetCashProvidedByUsedInOperatingActivities"]["units"]["USD"][2]["val"] = 0
    flags_zero = detect_us_sbc_dilution(
        entity_id=eid,
        cik=cik,
        exchange="XNAS",
        companyfacts_payload=zero_ocf_payload,
        as_of_utc=datetime(2025, 3, 1, 0, 0, tzinfo=UTC),
        raw_payload_reference=raw_ref,
        payload_sha256=sha,
    )
    f_zero_2024 = {f.reporting_period_end: f for f in flags_zero}[date(2024, 12, 31)]
    assert f_zero_2024.flag_status == "ACTIVE"
    assert f_zero_2024.evidence["details"]["ocf_status"] == "ZERO_OCF"

    no_sbc_payload = {
        "cik": 1045810,
        "facts": {
            "us-gaap": {
                "NetCashProvidedByUsedInOperatingActivities": companyfacts["facts"]["us-gaap"][
                    "NetCashProvidedByUsedInOperatingActivities"
                ]
            }
        },
    }
    flags_missing_sbc = detect_us_sbc_dilution(
        entity_id=eid,
        cik=cik,
        exchange="XNAS",
        companyfacts_payload=no_sbc_payload,
        as_of_utc=datetime(2025, 3, 1, 0, 0, tzinfo=UTC),
        raw_payload_reference=raw_ref,
        payload_sha256=sha,
    )
    assert len(flags_missing_sbc) == 1
    assert flags_missing_sbc[0].flag_status == "INDETERMINATE"
    assert flags_missing_sbc[0].metric_value is None

    no_shares_payload = {
        "cik": 1045810,
        "facts": {
            "us-gaap": {
                "ShareBasedCompensation": {
                    "units": {"USD": [companyfacts["facts"]["us-gaap"]["ShareBasedCompensation"]["units"]["USD"][0]]}
                },
                "NetCashProvidedByUsedInOperatingActivities": {
                    "units": {
                        "USD": [
                            companyfacts["facts"]["us-gaap"]["NetCashProvidedByUsedInOperatingActivities"]["units"]["USD"][0]
                        ]
                    }
                },
            }
        },
    }
    flags_missing_shares = detect_us_sbc_dilution(
        entity_id=eid,
        cik=cik,
        exchange="XNAS",
        companyfacts_payload=no_shares_payload,
        as_of_utc=datetime(2025, 3, 1, 0, 0, tzinfo=UTC),
        raw_payload_reference=raw_ref,
        payload_sha256=sha,
    )
    assert len(flags_missing_shares) == 1
    assert flags_missing_shares[0].flag_status == "INDETERMINATE"

    custom_reg = get_default_registry().with_overrides(
        {
            "US_SBC_DILUTION": {
                "threshold_value": Decimal("0.500000"),
                "sbc_to_ocf_threshold": 0.50,
                "yoy_diluted_share_growth_threshold": 0.20,
            }
        }
    )
    flags_custom = detect_us_sbc_dilution(
        entity_id=eid,
        cik=cik,
        exchange="XNAS",
        companyfacts_payload=companyfacts,
        as_of_utc=datetime(2024, 3, 1, 0, 0, tzinfo=UTC),
        raw_payload_reference=raw_ref,
        payload_sha256=sha,
        rule=custom_reg.get_rule(FLAG_US_SBC_DILUTION),
    )
    f_2023_custom = {f.reporting_period_end: f for f in flags_custom}[date(2023, 12, 31)]
    assert f_2023_custom.threshold_value == Decimal("0.500000")
    assert f_2023_custom.flag_status == "CLEARED"

    dilution_only_reg = get_default_registry().with_overrides(
        {"US_SBC_DILUTION": {"threshold_value": Decimal("0.500000"), "sbc_to_ocf_threshold": 0.50}}
    )
    flags_dil_only = detect_us_sbc_dilution(
        entity_id=eid,
        cik=cik,
        exchange="XNAS",
        companyfacts_payload=companyfacts,
        as_of_utc=datetime(2024, 3, 1, 0, 0, tzinfo=UTC),
        raw_payload_reference=raw_ref,
        payload_sha256=sha,
        rule=dilution_only_reg.get_rule(FLAG_US_SBC_DILUTION),
    )
    f_2023_dil = {f.reporting_period_end: f for f in flags_dil_only}[date(2023, 12, 31)]
    assert f_2023_dil.flag_status == "ACTIVE"
    assert f_2023_dil.threshold_value == Decimal("0.050000")
    assert f_2023_dil.metric_value == Decimal("0.078431")


def test_sec_edgar_pagination_and_live_mock_transport(tmp_path: Path) -> None:
    cik10 = "0000719739"
    eid = uuid4()
    store = RawPayloadStore(tmp_path)

    recent_payload = {
        "cik": cik10,
        "name": "SVB FINANCIAL GROUP",
        "filings": {
            "recent": {
                "accessionNumber": ["0001193125-23-065001"],
                "acceptanceDateTime": ["2023-03-10T21:15:00.000Z"],
                "filingDate": ["2023-03-10"],
                "reportDate": ["2023-03-10"],
                "form": ["8-K"],
                "items": ["4.01"],
                "primaryDocument": ["d8k_401.htm"],
                "primaryDocDescription": ["8-K"],
                "core_type": ["8-K"],
                "size": [1234],
                "fileNumber": ["001-39154"],
                "filmNumber": ["23720001"],
                "isXBRL": [0],
                "isInlineXBRL": [0],
                "isXBRLNumeric": [0],
            },
            "files": [
                {
                    "name": "CIK0000719739-submissions-001.json",
                    "filingFrom": "2018-01-01",
                    "filingTo": "2022-12-31",
                }
            ],
        },
    }
    archive_payload = {
        "accessionNumber": ["0001193125-20-050001"],
        "acceptanceDateTime": ["2020-03-05T21:30:00.000Z"],
        "filingDate": ["2020-03-05"],
        "reportDate": ["2020-03-05"],
        "form": ["8-K"],
        "items": ["4.02"],
        "primaryDocument": ["d8k_402.htm"],
        "primaryDocDescription": ["8-K"],
        "core_type": ["8-K"],
        "size": [2234],
        "fileNumber": ["001-39154"],
        "filmNumber": ["20720001"],
        "isXBRL": [0],
        "isInlineXBRL": [0],
        "isXBRLNumeric": [0],
    }

    requested_urls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requested_urls.append(str(request.url))
        assert "@" in request.headers.get("User-Agent", "")
        u = str(request.url)
        if u.endswith(f"submissions/CIK{cik10}.json"):
            return httpx.Response(200, json=recent_payload)
        if u.endswith("submissions/CIK0000719739-submissions-001.json"):
            return httpx.Response(200, json=archive_payload)
        if u.endswith("d8k_401.htm"):
            return httpx.Response(
                200,
                text=(
                    "<html><body>Item 4.01 KPMG LLP resigned as certifying accountant. "
                    "No disagreements.</body></html>"
                ),
            )
        if u.endswith("d8k_402.htm"):
            return httpx.Response(
                200,
                text="<html><body>Item 4.02(a) Non-reliance on previously issued financial statements.</body></html>",
            )
        return httpx.Response(404, json={"error": "not found"})

    client = httpx.Client(transport=httpx.MockTransport(handler))
    detector = UsForensicDetector(
        user_agent="PiTTest/1.0 (test@example.com)",
        payload_store=store,
        rate_limit_rps=8.0,
        http_client=client,
        include_live_feeds=True,
        fetch_documents=True,
        fetch_xbrl=False,
    )
    ctx = UsEntityContext(
        entity_id=eid,
        cik=cik10,
        exchange="XNAS",
        ticker="SIVB",
        legal_name="SVB FINANCIAL GROUP",
    )
    flags, diags = detector.detect_for_entity(ctx, as_of_utc=datetime(2025, 1, 1, 0, 0, tzinfo=UTC))
    assert diags == []
    assert any("CIK0000719739-submissions-001.json" in u for u in requested_urls)
    by_type = {f.flag_type: f for f in flags}
    assert FLAG_US_AUDITOR_RESIGNATION in by_type
    assert FLAG_US_ACCOUNTING_RESTATEMENT in by_type
    assert by_type[FLAG_US_AUDITOR_RESIGNATION].flag_status == "ACTIVE"
    assert by_type[FLAG_US_AUDITOR_RESIGNATION].evidence["details"]["classification"] == "RESIGNATION"
    assert by_type[FLAG_US_ACCOUNTING_RESTATEMENT].severity_level == "CRITICAL"


def test_us_step1_flags_mariadb_persistence_and_idempotency(tmp_path: Path) -> None:
    test_url = get_settings().test_database_url
    if not test_url:
        pytest.skip("TEST_DATABASE_URL is not configured.")
    try:
        engine = get_engine(test_url)
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
    except OperationalError as exc:
        pytest.skip(f"Test MariaDB not reachable: {exc}")

    store = RawPayloadStore(tmp_path)
    eid = uuid4()
    acc = f"0001999999-25-{uuid4().hex[:6]}"
    filed_at = datetime(2025, 4, 10, 20, 15, tzinfo=UTC)
    next_open = datetime(2025, 4, 11, 13, 30, tzinfo=UTC)

    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO entities (entity_id, entity_type, primary_country, legal_name, country, "
                "cik, status, source_provider, source_record_id, raw_payload_ref, processing_version) "
                "VALUES (:eid, 'EQUITY', 'US', 'US Detector DB Test Corp', 'US', '0001999999', "
                "'ACTIVE', 'test_prov', :src, 'ref', 'v1')"
            ),
            {"eid": str(eid), "src": f"us_det_test_{eid}"},
        )

    try:
        filing = _make_us_filing(
            entity_id=eid,
            cik="0001999999",
            filing_type="8-K",
            accession_number=acc,
            filed_at_utc=filed_at,
            next_exec_open_utc=next_open,
            items="4.01",
            tmp_store=store,
        )
        flags: list[Step1ForensicFlag] = detect_us_auditor_resignation(
            [filing],
            as_of_utc=datetime(2025, 5, 1, 0, 0, tzinfo=UTC),
            html_documents={
                acc: "<html><body>Item 4.01 Marcum LLP resigned as certifying accountant.</body></html>"
            },
        )
        assert len(flags) == 1

        t1 = datetime(2025, 5, 2, 12, 0, tzinfo=UTC)
        t2 = t1 + timedelta(hours=4)

        with session_scope(test_url) as session:
            sync_step1_rule_versions(session)
            upsert_step1_forensic_flags(session, flags, verified_at_utc=t1)

        with session_scope(test_url) as session:
            upsert_step1_forensic_flags(session, flags, verified_at_utc=t2)
            pre_rows = query_step1_flags_as_of(
                session,
                entity_id=eid,
                as_of_utc=filed_at + timedelta(minutes=5),
            )
            assert pre_rows == []
            post_rows = query_step1_flags_as_of(
                session,
                entity_id=eid,
                as_of_utc=next_open,
            )
            assert len(post_rows) == 1
            row = post_rows[0]
            assert row.flag_type == FLAG_US_AUDITOR_RESIGNATION
            assert row.first_detected_at.replace(tzinfo=UTC) == t1
            assert row.last_verified_at.replace(tzinfo=UTC) == t2
    finally:
        with engine.begin() as conn:
            conn.execute(text("DELETE FROM forensic_flags WHERE entity_id = :eid"), {"eid": str(eid)})
            conn.execute(text("DELETE FROM entities WHERE entity_id = :eid"), {"eid": str(eid)})
