from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import ValidationError
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError, OperationalError

from forensics.evidence import (
    EvidenceRef,
    build_provenance_evidence,
    sanitize_evidence_details,
)
from forensics.forensic_service import ForensicService
from forensics.india_detectors import (
    FLAG_IN_AUDITOR_RESIGNATION,
    FLAG_IN_PROMOTER_PLEDGE_SPIKE,
    FLAG_IN_RPT_EXPOSURE,
    FLAG_IN_SEBI_ORDER,
    FLAG_IN_STANDALONE_CONSOLIDATED_DIVERGENCE,
    FinancialResultPeriodRecord,
    PromoterPledgeObservation,
    RptFinancialInput,
    SebiOrderRecord,
    evaluate_auditor_resignation_filings,
    evaluate_promoter_pledge_spikes,
    evaluate_rpt_record,
    evaluate_sebi_orders_and_announcements,
    evaluate_standalone_consolidated_divergence,
    get_step1_india_rules,
    resolve_historical_entity_ticker,
)
from forensics.models import Step1ForensicFlag
from forensics.rule_engine import (
    ForensicRuleRegistry,
    get_default_registry,
    query_step1_flags_as_of,
    sync_step1_rule_versions,
    upsert_step1_forensic_flags,
)
from forensics.us_detectors import (
    FLAG_US_ACCOUNTING_RESTATEMENT,
    FLAG_US_AUDITOR_RESIGNATION,
    FLAG_US_SBC_DILUTION,
    UsFilingRecord,
    detect_us_accounting_restatement,
    detect_us_auditor_resignation,
    detect_us_form4_cluster_selling,
    detect_us_sbc_dilution,
    resolve_historical_us_entity,
)
from pit_research.calendars.execution_mapper import map_to_next_exec_session
from pit_research.config import get_settings
from pit_research.db.engine import get_engine, session_scope
from pit_research.db.temporal import ensure_utc
from pit_research.ingestion.base import RawPayloadStore


@dataclass(frozen=True)
class _InFilingStub:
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


def _require_test_db() -> str:
    test_url = get_settings().test_database_url
    if not test_url:
        pytest.skip("TEST_DATABASE_URL is not configured.")
    try:
        engine = get_engine(test_url)
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
    except OperationalError as exc:
        pytest.skip(f"Test MariaDB not reachable: {exc}")
    return test_url


def _make_us_filing(
    *,
    entity_id: UUID,
    tmp_store: RawPayloadStore,
    cik: str = "0000320193",
    exchange: str = "XNAS",
    ticker: str = "VERIFUS",
    filing_type: str,
    accession_number: str,
    filed_at_utc: datetime,
    reporting_period_end: date | None = None,
    primary_document: str | None = "doc.htm",
    items: str = "",
    extra_meta: dict[str, Any] | None = None,
) -> UsFilingRecord:
    raw_ref, sha = tmp_store.save_json(
        "sec_edgar",
        "verifier_filing",
        {"accession_number": accession_number, "filing_type": filing_type},
    )
    mapped = map_to_next_exec_session(exchange, filed_at_utc)
    meta: dict[str, Any] = {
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
        entity_id=entity_id,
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
        next_exec_session_open_utc=mapped.next_exec_session_open_utc,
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
    owner_name: str = "Insider One",
    is_officer: str = "1",
    aff_10b5_1: str = "0",
    tx_date: str = "2025-03-03",
    tx_code: str = "S",
    shares: str = "1000",
    acq_disp: str = "D",
) -> bytes:
    orig_tag = f"<dateOfOriginalSubmission>{date_of_orig}</dateOfOriginalSubmission>" if date_of_orig else ""
    xml = f"""<?xml version="1.0"?>
<ownershipDocument>
  <documentType>{doc_type}</documentType>
  <periodOfReport>{tx_date}</periodOfReport>
  {orig_tag}
  <issuer>
    <issuerCik>{issuer_cik}</issuerCik>
    <issuerName>Verifier Corp</issuerName>
    <issuerTradingSymbol>VRFY</issuerTradingSymbol>
  </issuer>
  <reportingOwner>
    <reportingOwnerId>
      <rptOwnerCik>{owner_cik}</rptOwnerCik>
      <rptOwnerName>{owner_name}</rptOwnerName>
    </reportingOwnerId>
    <reportingOwnerRelationship>
      <isDirector>0</isDirector>
      <isOfficer>{is_officer}</isOfficer>
      <isTenPercentOwner>0</isTenPercentOwner>
      <officerTitle>EVP</officerTitle>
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
      </transactionCoding>
      <transactionAmounts>
        <transactionShares><value>{shares}</value></transactionShares>
        <transactionPricePerShare><value>50.00</value></transactionPricePerShare>
        <transactionAcquiredDisposedCode><value>{acq_disp}</value></transactionAcquiredDisposedCode>
      </transactionAmounts>
    </nonDerivativeTransaction>
  </nonDerivativeTable>
</ownershipDocument>"""
    return xml.encode("utf-8")


def _in_rule(flag_type: str) -> Any:
    return {r.flag_type: r for r in get_step1_india_rules()}[flag_type]


def test_property1_timestamp_integrity_and_xbrl_form4_anchor(tmp_path: Path) -> None:
    store = RawPayloadStore(tmp_path)
    eid = uuid4()
    raw_ref, sha = store.save_json("sec_edgar", "cf_stub", {"ok": True})

    with pytest.raises(ValidationError):
        Step1ForensicFlag(
            entity_id=eid,
            flag_type=FLAG_US_AUDITOR_RESIGNATION,
            market="US",
            exchange="XNAS",
            rule_id=FLAG_US_AUDITOR_RESIGNATION,
            rule_version="v1.0.0",
            category="AUDITOR",
            severity_score=Decimal("75"),
            severity_level="HIGH",
            filed_at_utc=datetime(2025, 3, 4, 21, 0),
            source_published_at=datetime(2025, 3, 4, 21, 0, tzinfo=UTC),
            source_timezone="America/New_York",
            next_exec_session_open_utc=datetime(2025, 3, 5, 14, 30, tzinfo=UTC),
            source_ref="https://sec.gov/1",
            source_record_id="acc-naive",
            source_provider="sec_edgar",
            payload_sha256=sha,
            evidence={"raw_payload_reference": raw_ref},
            evidence_summary="naive check",
        )

    f1 = _make_us_filing(
        entity_id=eid,
        tmp_store=store,
        filing_type="4",
        accession_number="0000320193-25-000101",
        filed_at_utc=datetime(2025, 3, 5, 22, 0, tzinfo=UTC),
    )
    f2 = _make_us_filing(
        entity_id=eid,
        tmp_store=store,
        filing_type="4",
        accession_number="0000320193-25-000102",
        filed_at_utc=datetime(2025, 3, 6, 22, 0, tzinfo=UTC),
    )
    f3 = _make_us_filing(
        entity_id=eid,
        tmp_store=store,
        filing_type="4",
        accession_number="0000320193-25-000103",
        filed_at_utc=datetime(2025, 3, 10, 22, 15, tzinfo=UTC),
    )
    xml_docs = {
        f1.accession_number: _form4_xml(owner_cik="0001000001", owner_name="One", tx_date="2025-03-03"),
        f2.accession_number: _form4_xml(owner_cik="0001000002", owner_name="Two", tx_date="2025-03-04"),
        f3.accession_number: _form4_xml(owner_cik="0001000003", owner_name="Three", tx_date="2025-03-05"),
    }

    early_flags = detect_us_form4_cluster_selling(
        [f1, f2, f3],
        as_of_utc=datetime(2025, 3, 6, 23, 0, tzinfo=UTC),
        xml_documents=xml_docs,
    )
    assert early_flags == []

    cluster_flags = detect_us_form4_cluster_selling(
        [f1, f2, f3],
        as_of_utc=datetime(2025, 3, 11, 0, 0, tzinfo=UTC),
        xml_documents=xml_docs,
    )
    assert len(cluster_flags) == 1
    cf = cluster_flags[0]
    assert cf.filed_at_utc == datetime(2025, 3, 10, 22, 15, tzinfo=UTC)
    assert cf.filed_at_utc.date() != date(2025, 3, 5)
    assert cf.filed_at_utc.tzinfo is not None and cf.filed_at_utc.utcoffset() == timedelta(0)
    assert cf.next_exec_session_open_utc == datetime(2025, 3, 11, 13, 30, tzinfo=UTC)

    companyfacts = {
        "cik": 320193,
        "facts": {
            "us-gaap": {
                "ShareBasedCompensation": {
                    "units": {
                        "USD": [
                            {
                                "start": "2024-01-01",
                                "end": "2024-12-31",
                                "val": 300000000,
                                "accn": "0000320193-25-000010",
                                "fy": 2024,
                                "fp": "FY",
                                "form": "10-K",
                                "filed": "2025-02-21",
                            }
                        ]
                    }
                },
                "NetCashProvidedByUsedInOperatingActivities": {
                    "units": {
                        "USD": [
                            {
                                "start": "2024-01-01",
                                "end": "2024-12-31",
                                "val": 1000000000,
                                "accn": "0000320193-25-000010",
                                "fy": 2024,
                                "fp": "FY",
                                "form": "10-K",
                                "filed": "2025-02-21",
                            }
                        ]
                    }
                },
                "WeightedAverageNumberOfDilutedSharesOutstanding": {
                    "units": {
                        "shares": [
                            {
                                "start": "2023-01-01",
                                "end": "2023-12-31",
                                "val": 100000000,
                                "accn": "0000320193-24-000010",
                                "fy": 2023,
                                "fp": "FY",
                                "form": "10-K",
                                "filed": "2024-02-20",
                            },
                            {
                                "start": "2024-01-01",
                                "end": "2024-12-31",
                                "val": 101000000,
                                "accn": "0000320193-25-000010",
                                "fy": 2024,
                                "fp": "FY",
                                "form": "10-K",
                                "filed": "2025-02-21",
                            },
                        ]
                    }
                },
            }
        },
    }
    sbc_before_filed = detect_us_sbc_dilution(
        entity_id=eid,
        cik="0000320193",
        exchange="XNAS",
        companyfacts_payload=companyfacts,
        as_of_utc=datetime(2025, 2, 1, 0, 0, tzinfo=UTC),
        raw_payload_reference=raw_ref,
        payload_sha256=sha,
    )
    assert len(sbc_before_filed) == 1
    assert sbc_before_filed[0].flag_status == "INDETERMINATE"

    sbc_after_filed = detect_us_sbc_dilution(
        entity_id=eid,
        cik="0000320193",
        exchange="XNAS",
        companyfacts_payload=companyfacts,
        as_of_utc=datetime(2025, 2, 22, 0, 0, tzinfo=UTC),
        raw_payload_reference=raw_ref,
        payload_sha256=sha,
    )
    assert len(sbc_after_filed) == 1
    assert sbc_after_filed[0].flag_status == "ACTIVE"
    assert sbc_after_filed[0].reporting_period_end == date(2024, 12, 31)
    assert sbc_after_filed[0].filed_at_utc.date() == date(2025, 2, 21)
    assert sbc_after_filed[0].next_exec_session_open_utc >= sbc_after_filed[0].filed_at_utc


def test_property2_execution_mapping_boundaries_and_holidays(tmp_path: Path) -> None:
    store = RawPayloadStore(tmp_path)
    eid = uuid4()

    exact_open = _make_us_filing(
        entity_id=eid,
        tmp_store=store,
        filing_type="8-K",
        accession_number="0000320193-25-000201",
        filed_at_utc=datetime(2025, 2, 18, 14, 30, 0, tzinfo=UTC),
        items="4.01",
    )
    plus_one_sec = _make_us_filing(
        entity_id=eid,
        tmp_store=store,
        filing_type="8-K",
        accession_number="0000320193-25-000202",
        filed_at_utc=datetime(2025, 2, 18, 14, 30, 1, tzinfo=UTC),
        items="4.01",
    )
    after_hours = _make_us_filing(
        entity_id=eid,
        tmp_store=store,
        filing_type="8-K",
        accession_number="0000320193-25-000203",
        filed_at_utc=datetime(2025, 2, 18, 22, 0, 0, tzinfo=UTC),
        items="4.01",
    )
    us_holiday = _make_us_filing(
        entity_id=eid,
        tmp_store=store,
        filing_type="8-K",
        accession_number="0000320193-25-000204",
        filed_at_utc=datetime(2025, 2, 17, 15, 0, 0, tzinfo=UTC),
        items="4.01",
    )
    us_docs = {
        f.accession_number: "<html><body>Item 4.01 KPMG LLP resigned as certifying accountant.</body></html>"
        for f in (exact_open, plus_one_sec, after_hours, us_holiday)
    }

    us_flags = detect_us_auditor_resignation(
        [exact_open, plus_one_sec, after_hours, us_holiday],
        as_of_utc=datetime(2025, 3, 1, 0, 0, tzinfo=UTC),
        html_documents=us_docs,
    )
    by_acc = {f.source_record_id: f for f in us_flags}
    assert by_acc[exact_open.accession_number].next_exec_session_open_utc == datetime(2025, 2, 18, 14, 30, tzinfo=UTC)
    assert by_acc[plus_one_sec.accession_number].next_exec_session_open_utc == datetime(2025, 2, 19, 14, 30, tzinfo=UTC)
    assert by_acc[after_hours.accession_number].next_exec_session_open_utc == datetime(2025, 2, 19, 14, 30, tzinfo=UTC)
    assert by_acc[us_holiday.accession_number].next_exec_session_open_utc == datetime(2025, 2, 18, 14, 30, tzinfo=UTC)

    raw_ref, sha = store.save_json("nse_india", "in_boundary", {"ok": True})
    in_exact_open_utc = datetime(2025, 8, 14, 3, 45, 0, tzinfo=UTC)
    in_plus_one_utc = datetime(2025, 8, 14, 3, 45, 1, tzinfo=UTC)
    in_holiday_utc = datetime(2025, 8, 15, 5, 0, 0, tzinfo=UTC)

    in_filings = [
        _InFilingStub(
            filing_id=uuid4(),
            entity_id=eid,
            market="IN",
            exchange="XNSE",
            filing_type="Change in Auditors",
            headline="Resignation of Statutory Auditor M/s Test & Co LLP due to fee issue",
            reporting_period_end=None,
            source_published_at=in_exact_open_utc,
            source_timezone="Asia/Kolkata",
            published_at_utc=in_exact_open_utc,
            next_exec_session_open_utc=datetime(1970, 1, 1, tzinfo=UTC),
            source_provider="nse_india",
            source_record_id="IN_OPEN_EQ",
            source_url="https://nsearchives.nseindia.in/1.pdf",
            raw_payload_reference=raw_ref,
            payload_sha256=sha,
        ),
        _InFilingStub(
            filing_id=uuid4(),
            entity_id=eid,
            market="IN",
            exchange="XNSE",
            filing_type="Change in Auditors",
            headline="Resignation of Statutory Auditor M/s Test & Co LLP due to fee issue",
            reporting_period_end=None,
            source_published_at=in_plus_one_utc,
            source_timezone="Asia/Kolkata",
            published_at_utc=in_plus_one_utc,
            next_exec_session_open_utc=datetime(1970, 1, 1, tzinfo=UTC),
            source_provider="nse_india",
            source_record_id="IN_OPEN_PLUS1",
            source_url="https://nsearchives.nseindia.in/2.pdf",
            raw_payload_reference=raw_ref,
            payload_sha256=sha,
        ),
        _InFilingStub(
            filing_id=uuid4(),
            entity_id=eid,
            market="IN",
            exchange="XNSE",
            filing_type="Change in Auditors",
            headline="Resignation of Statutory Auditor M/s Test & Co LLP due to fee issue",
            reporting_period_end=None,
            source_published_at=in_holiday_utc,
            source_timezone="Asia/Kolkata",
            published_at_utc=in_holiday_utc,
            next_exec_session_open_utc=datetime(1970, 1, 1, tzinfo=UTC),
            source_provider="nse_india",
            source_record_id="IN_HOLIDAY",
            source_url="https://nsearchives.nseindia.in/3.pdf",
            raw_payload_reference=raw_ref,
            payload_sha256=sha,
        ),
    ]
    in_flags = evaluate_auditor_resignation_filings(
        in_filings,
        _in_rule(FLAG_IN_AUDITOR_RESIGNATION),
        as_of_utc=datetime(2025, 8, 20, 0, 0, tzinfo=UTC),
    )
    in_by_id = {f.source_record_id: f for f in in_flags}
    assert in_by_id["IN_OPEN_EQ"].next_exec_session_open_utc == datetime(2025, 8, 14, 3, 45, 0, tzinfo=UTC)
    assert in_by_id["IN_OPEN_PLUS1"].next_exec_session_open_utc == datetime(2025, 8, 18, 3, 45, 0, tzinfo=UTC)
    assert in_by_id["IN_HOLIDAY"].next_exec_session_open_utc == datetime(2025, 8, 18, 3, 45, 0, tzinfo=UTC)
    for flag in [*us_flags, *in_flags]:
        assert flag.next_exec_session_open_utc >= flag.filed_at_utc


def test_property3_evidence_completeness_and_no_raw_blob_duplication(tmp_path: Path) -> None:
    store = RawPayloadStore(tmp_path)
    raw_ref, sha = store.save_bytes("sec_edgar", "8k", b"<html>Item 4.02 non-reliance</html>", ext="htm")
    eid = uuid4()
    filed_utc = datetime(2025, 4, 2, 21, 0, tzinfo=UTC)
    filing = _make_us_filing(
        entity_id=eid,
        tmp_store=store,
        filing_type="8-K",
        accession_number="0000320193-25-000301",
        filed_at_utc=filed_utc,
        items="4.02",
    )
    flags = detect_us_accounting_restatement(
        [filing],
        as_of_utc=datetime(2025, 4, 10, 0, 0, tzinfo=UTC),
        html_documents={filing.accession_number: "<html><body>Item 4.02(a) Non-reliance.</body></html>"},
    )
    assert len(flags) == 1
    flag = flags[0]
    assert flag.source_ref
    assert flag.source_provider == "sec_edgar"
    assert flag.source_record_id == filing.accession_number
    assert len(flag.payload_sha256) == 64
    assert flag.evidence["raw_payload_reference"] == filing.raw_payload_reference
    assert not any(k in flag.evidence for k in ("raw_html", "raw_xml", "raw_pdf", "raw_payload", "full_text"))

    with pytest.raises(ValueError, match="must not duplicate raw payload"):
        sanitize_evidence_details({"raw_html": "<html>huge</html>"})
    with pytest.raises(ValueError, match="must not duplicate raw payload"):
        build_provenance_evidence(
            EvidenceRef(
                raw_payload_reference=raw_ref,
                payload_sha256=sha,
                source_provider="sec_edgar",
                source_record_id="acc-blob",
                source_ref="https://sec.gov/1",
                filed_at_utc=filed_utc,
                source_published_at=filed_utc,
                source_timezone="America/New_York",
                next_exec_session_open_utc=datetime(2025, 4, 3, 13, 30, tzinfo=UTC),
            ),
            details={"raw_xml": "<xml/>"},
        )


def test_property8_and_9_thresholds_amendments_duplicates_and_missing_data(tmp_path: Path) -> None:
    store = RawPayloadStore(tmp_path)
    eid = uuid4()
    raw_ref, sha = store.save_json("forensics", "boundary", {"ok": True})

    f_d0 = _make_us_filing(
        entity_id=eid,
        tmp_store=store,
        filing_type="4",
        accession_number="0000320193-25-000401",
        filed_at_utc=datetime(2025, 3, 3, 21, 0, tzinfo=UTC),
    )
    f_d7 = _make_us_filing(
        entity_id=eid,
        tmp_store=store,
        filing_type="4",
        accession_number="0000320193-25-000402",
        filed_at_utc=datetime(2025, 3, 10, 21, 0, tzinfo=UTC),
    )
    f_d14 = _make_us_filing(
        entity_id=eid,
        tmp_store=store,
        filing_type="4",
        accession_number="0000320193-25-000403",
        filed_at_utc=datetime(2025, 3, 17, 21, 0, tzinfo=UTC),
    )
    f_d15 = _make_us_filing(
        entity_id=eid,
        tmp_store=store,
        filing_type="4",
        accession_number="0000320193-25-000404",
        filed_at_utc=datetime(2025, 3, 18, 21, 0, tzinfo=UTC),
    )
    f_d14_dup = _make_us_filing(
        entity_id=eid,
        tmp_store=store,
        filing_type="4",
        accession_number="0000320193-25-000405",
        filed_at_utc=datetime(2025, 3, 17, 21, 5, tzinfo=UTC),
    )
    f_d14_amend = _make_us_filing(
        entity_id=eid,
        tmp_store=store,
        filing_type="4/A",
        accession_number="0000320193-25-000406",
        filed_at_utc=datetime(2025, 3, 18, 12, 0, tzinfo=UTC),
    )
    xmls = {
        f_d0.accession_number: _form4_xml(owner_cik="0001000001", owner_name="A", tx_date="2025-03-01"),
        f_d7.accession_number: _form4_xml(owner_cik="0001000002", owner_name="B", tx_date="2025-03-08"),
        f_d14.accession_number: _form4_xml(owner_cik="0001000003", owner_name="C", tx_date="2025-03-15"),
        f_d15.accession_number: _form4_xml(owner_cik="0001000003", owner_name="C", tx_date="2025-03-16"),
        f_d14_dup.accession_number: _form4_xml(owner_cik="0001000002", owner_name="B", tx_date="2025-03-09"),
        f_d14_amend.accession_number: _form4_xml(
            doc_type="4/A",
            date_of_orig="2025-03-17",
            owner_cik="0001000003",
            owner_name="C",
            tx_date="2025-03-15",
            aff_10b5_1="1",
        ),
    }

    assert (
        detect_us_form4_cluster_selling(
            [f_d0, f_d7, f_d14_dup],
            as_of_utc=datetime(2025, 3, 25, 0, 0, tzinfo=UTC),
            xml_documents=xmls,
        )
        == []
    )
    assert (
        detect_us_form4_cluster_selling(
            [f_d0, f_d7, f_d15],
            as_of_utc=datetime(2025, 3, 25, 0, 0, tzinfo=UTC),
            xml_documents=xmls,
        )
        == []
    )
    exact_14 = detect_us_form4_cluster_selling(
        [f_d0, f_d7, f_d14],
        as_of_utc=datetime(2025, 3, 25, 0, 0, tzinfo=UTC),
        xml_documents=xmls,
    )
    assert len(exact_14) == 1
    assert exact_14[0].metric_value == Decimal("3.000000")

    amended_out = detect_us_form4_cluster_selling(
        [f_d0, f_d7, f_d14, f_d14_amend],
        as_of_utc=datetime(2025, 3, 25, 0, 0, tzinfo=UTC),
        xml_documents=xmls,
    )
    assert amended_out == []

    orig_10k = _make_us_filing(
        entity_id=eid,
        tmp_store=store,
        filing_type="10-K",
        accession_number="0000320193-25-000500",
        filed_at_utc=datetime(2025, 2, 15, 21, 0, tzinfo=UTC),
        reporting_period_end=date(2024, 12, 31),
    )
    amend_10ka = _make_us_filing(
        entity_id=eid,
        tmp_store=store,
        filing_type="10-K/A",
        accession_number="0000320193-25-000501",
        filed_at_utc=datetime(2025, 3, 15, 21, 0, tzinfo=UTC),
        reporting_period_end=date(2024, 12, 31),
    )
    restate_flags = detect_us_accounting_restatement(
        [orig_10k, amend_10ka],
        as_of_utc=datetime(2025, 4, 1, 0, 0, tzinfo=UTC),
        html_documents={
            amend_10ka.accession_number: (
                "<html><body>Explanatory Note: This Amendment is filed to restate previously issued "
                "financial statements due to non-reliance.</body></html>"
            )
        },
    )
    assert len(restate_flags) == 1
    assert restate_flags[0].flag_status == "ACTIVE"
    assert restate_flags[0].evidence["details"]["original_filing_accession"] == orig_10k.accession_number

    pledge_rule = _in_rule(FLAG_IN_PROMOTER_PLEDGE_SPIKE)
    p_base = PromoterPledgeObservation(
        symbol="VRFY",
        quarter_end=date(2025, 3, 31),
        filed_at_utc=datetime(2025, 4, 15, 10, 0, tzinfo=UTC),
        source_published_at=datetime(2025, 4, 15, 10, 0, tzinfo=UTC),
        source_provider="nse_india_shp",
        source_record_id="VRFY:Q1",
        source_ref="ref1",
        payload_sha256=sha,
        promoter_holding_pct=Decimal("50.00"),
        pledged_pct_of_promoter_holding=Decimal("10.00"),
        pledged_pct_of_total_shares=Decimal("5.00"),
    )
    p_499 = p_base.model_copy(
        update={
            "quarter_end": date(2025, 6, 30),
            "filed_at_utc": datetime(2025, 7, 15, 10, 0, tzinfo=UTC),
            "source_record_id": "VRFY:Q2_499",
            "pledged_pct_of_promoter_holding": Decimal("14.99"),
        }
    )
    p_500 = p_499.model_copy(
        update={
            "source_record_id": "VRFY:Q2_500",
            "pledged_pct_of_promoter_holding": Decimal("15.00"),
        }
    )
    p_2499 = p_base.model_copy(
        update={
            "quarter_end": date(2025, 6, 30),
            "filed_at_utc": datetime(2025, 7, 15, 10, 0, tzinfo=UTC),
            "source_record_id": "VRFY:Q2_2499",
            "pledged_pct_of_promoter_holding": Decimal("24.99"),
        }
    )
    p_2500 = p_2499.model_copy(
        update={
            "source_record_id": "VRFY:Q2_2500",
            "pledged_pct_of_promoter_holding": Decimal("25.00"),
        }
    )
    assert (
        evaluate_promoter_pledge_spikes(
            eid, "XNSE", [p_base, p_499], pledge_rule, datetime(2025, 8, 1, tzinfo=UTC)
        )
        == []
    )
    f_500 = evaluate_promoter_pledge_spikes(
        eid, "XNSE", [p_base, p_500], pledge_rule, datetime(2025, 8, 1, tzinfo=UTC)
    )
    assert len(f_500) == 1
    assert f_500[0].metric_value == Decimal("5.000000")

    f_2499_from_21 = evaluate_promoter_pledge_spikes(
        eid,
        "XNSE",
        [p_base.model_copy(update={"pledged_pct_of_promoter_holding": Decimal("21.00")}), p_2499],
        pledge_rule,
        datetime(2025, 8, 1, tzinfo=UTC),
    )
    assert f_2499_from_21 == []
    f_2500_from_21 = evaluate_promoter_pledge_spikes(
        eid,
        "XNSE",
        [p_base.model_copy(update={"pledged_pct_of_promoter_holding": Decimal("21.00")}), p_2500],
        pledge_rule,
        datetime(2025, 8, 1, tzinfo=UTC),
    )
    assert len(f_2500_from_21) == 1
    assert f_2500_from_21[0].evidence["triggered_by_total_level"] is True

    rpt_rule = _in_rule(FLAG_IN_RPT_EXPOSURE)
    rpt_below = RptFinancialInput(
        entity_id=eid,
        source_record_id="RPT_0999",
        source_ref="ref",
        payload_sha256=sha,
        filed_at_utc=datetime(2025, 10, 18, 12, 0, tzinfo=UTC),
        source_published_at=datetime(2025, 10, 18, 12, 0, tzinfo=UTC),
        reporting_period_end=date(2025, 9, 30),
        basis="STANDALONE",
        period_kind="HALF_YEARLY",
        rpt_amount_raw=Decimal("9.99"),
        rpt_unit="CRORES",
        total_revenue_raw=Decimal("100"),
        revenue_unit="CRORES",
    )
    rpt_at = rpt_below.model_copy(update={"source_record_id": "RPT_1000", "rpt_amount_raw": Decimal("10.00")})
    assert evaluate_rpt_record(rpt_below, rpt_rule) is None
    f_rpt_at = evaluate_rpt_record(rpt_at, rpt_rule)
    assert f_rpt_at is not None and f_rpt_at.flag_status == "ACTIVE"

    div_rule = _in_rule(FLAG_IN_STANDALONE_CONSOLIDATED_DIVERGENCE)
    t_fin = datetime(2025, 5, 1, 12, 0, tzinfo=UTC)
    c_249 = FinancialResultPeriodRecord(
        symbol="VRFY",
        basis="CONSOLIDATED",
        from_date=date(2025, 1, 1),
        to_date=date(2025, 3, 31),
        is_cumulative=False,
        filed_at_utc=t_fin,
        source_published_at=t_fin,
        source_record_id="VRFY:C_249",
        source_ref="ref",
        payload_sha256=sha,
        pat_inr=Decimal("1000"),
    )
    s_249 = c_249.model_copy(
        update={"basis": "STANDALONE", "source_record_id": "VRFY:S_249", "pat_inr": Decimal("751")}
    )
    s_250 = c_249.model_copy(
        update={"basis": "STANDALONE", "source_record_id": "VRFY:S_250", "pat_inr": Decimal("750")}
    )
    c_zero = c_249.model_copy(update={"source_record_id": "VRFY:C_ZERO", "pat_inr": Decimal("0")})
    assert (
        evaluate_standalone_consolidated_divergence(
            eid, "XNSE", [c_249, s_249], div_rule, datetime(2025, 5, 10, tzinfo=UTC)
        )
        == []
    )
    f_div_250 = evaluate_standalone_consolidated_divergence(
        eid, "XNSE", [c_249, s_250], div_rule, datetime(2025, 5, 10, tzinfo=UTC)
    )
    assert len(f_div_250) == 1 and f_div_250[0].metric_value == Decimal("0.250000")
    f_div_zero = evaluate_standalone_consolidated_divergence(
        eid, "XNSE", [c_zero, s_250], div_rule, datetime(2025, 5, 10, tzinfo=UTC)
    )
    assert len(f_div_zero) == 1
    assert f_div_zero[0].flag_status == "INDETERMINATE"
    assert f_div_zero[0].metric_value is None

    unavail_us = detect_us_auditor_resignation(
        [
            _make_us_filing(
                entity_id=eid,
                tmp_store=store,
                filing_type="8-K",
                accession_number="0000320193-25-000601",
                filed_at_utc=datetime(2025, 4, 10, 21, 0, tzinfo=UTC),
                items="4.01",
            )
        ],
        as_of_utc=datetime(2025, 5, 1, 0, 0, tzinfo=UTC),
    )
    assert len(unavail_us) == 1
    assert unavail_us[0].flag_status == "INDETERMINATE"
    assert unavail_us[0].metric_value is None

    sebi_future = SebiOrderRecord(
        order_id="SEBI:999001",
        title="Adjudication Order in the matter of Verifier India Limited",
        entity_name="Verifier India Limited",
        order_date=date(2026, 6, 10),
        publication_timestamp_utc=datetime(2026, 6, 10, 18, 29, 59, tzinfo=UTC),
        source_published_at=datetime(2026, 6, 10, 18, 29, 59, tzinfo=UTC),
        order_type="ADJUDICATION_ORDER",
        violation_category="LODR_DISCLOSURE",
        outcome_status="FINAL_ORDER",
        source_provider="sebi_orders",
        source_ref="https://www.sebi.gov.in/order_999001.html",
        raw_payload_reference=raw_ref,
        payload_sha256=sha,
    )
    assert (
        evaluate_sebi_orders_and_announcements(
            [(eid, "Verifier India Limited", "VRFYIN", "INE999A01010", "XNSE")],
            [sebi_future],
            [],
            _in_rule(FLAG_IN_SEBI_ORDER),
            as_of_utc=datetime(2026, 6, 1, 0, 0, tzinfo=UTC),
        )
        == []
    )


@pytest.mark.integration
def test_properties4_5_6_7_10_mariadb_pit_identity_leakage_rules_and_idempotency(tmp_path: Path) -> None:
    test_url = _require_test_db()
    engine = get_engine(test_url)
    store = RawPayloadStore(tmp_path)
    raw_ref, sha = store.save_json("sec_edgar", "pit_verifier_db", {"source": "verifier"})

    us_eid = uuid4()
    in_eid = uuid4()
    src_tag = uuid4().hex[:10]
    us_cik = f"00{int(uuid4().int % 90000000) + 10000000}"
    future_acc = f"0009999999-26-{src_tag[:6]}"
    past_acc = f"0009999999-25-{src_tag[:6]}"

    past_filed_utc = datetime(2025, 5, 1, 20, 30, 0, tzinfo=UTC)
    past_open_utc = map_to_next_exec_session("XNAS", past_filed_utc).next_exec_session_open_utc
    future_filed_utc = datetime(2026, 6, 15, 20, 30, 0, tzinfo=UTC)
    future_open_utc = map_to_next_exec_session("XNAS", future_filed_utc).next_exec_session_open_utc
    in_filed_utc = datetime(2025, 7, 10, 11, 30, 0, tzinfo=UTC)
    in_mapped = map_to_next_exec_session("XNSE", in_filed_utc)

    t_run1 = datetime(2025, 8, 1, 10, 0, 0, tzinfo=UTC)
    t_run2 = datetime(2025, 8, 2, 10, 0, 0, tzinfo=UTC)
    custom_rule_ver = f"v1.1.{src_tag[:6]}"

    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO entities (entity_id, entity_type, primary_country, legal_name, country, "
                "cik, status, source_provider, source_record_id, raw_payload_ref, processing_version) "
                "VALUES (:eid, 'EQUITY', 'US', 'PiT Verifier US Corp', 'US', :cik, "
                "'ACTIVE', 'test_pit_ver', :src, :ref, 'v1')"
            ),
            {"eid": str(us_eid), "cik": us_cik, "src": f"us_{src_tag}", "ref": raw_ref},
        )
        conn.execute(
            text(
                "INSERT INTO entities (entity_id, entity_type, primary_country, legal_name, country, "
                "isin, status, source_provider, source_record_id, raw_payload_ref, processing_version) "
                "VALUES (:eid, 'EQUITY', 'IN', 'PiT Verifier India Ltd', 'IN', 'INE888Z01019', "
                "'ACTIVE', 'test_pit_ver', :src, :ref, 'v1')"
            ),
            {"eid": str(in_eid), "src": f"in_{src_tag}", "ref": raw_ref},
        )
        conn.execute(
            text(
                "INSERT INTO security_identifiers "
                "(identifier_id, entity_id, ticker, cik, exchange, valid_from, valid_to, "
                "source_provider, source_record_id, raw_payload_ref, processing_version) "
                "VALUES "
                "(:id1, :us_eid, 'OLDUS', :cik, 'XNAS', '2021-01-01 00:00:00', '2023-06-01 13:30:00', "
                "'test_pit_ver', :s1, :ref, 'v1'), "
                "(:id2, :us_eid, 'NEWUS', :cik, 'XNAS', '2023-06-01 13:30:00', NULL, "
                "'test_pit_ver', :s2, :ref, 'v1'), "
                "(:id3, :in_eid, 'OLDIN', NULL, 'XNSE', '2021-01-01 00:00:00', '2023-06-01 03:45:00', "
                "'test_pit_ver', :s3, :ref, 'v1'), "
                "(:id4, :in_eid, 'NEWIN', NULL, 'XNSE', '2023-06-01 03:45:00', NULL, "
                "'test_pit_ver', :s4, :ref, 'v1')"
            ),
            {
                "id1": str(uuid4()),
                "id2": str(uuid4()),
                "id3": str(uuid4()),
                "id4": str(uuid4()),
                "us_eid": str(us_eid),
                "in_eid": str(in_eid),
                "cik": us_cik,
                "s1": f"id1_{src_tag}",
                "s2": f"id2_{src_tag}",
                "s3": f"id3_{src_tag}",
                "s4": f"id4_{src_tag}",
                "ref": raw_ref,
            },
        )
        conn.execute(
            text(
                "INSERT INTO filings "
                "(filing_id, entity_id, market, exchange, filing_type, accession_number, headline, "
                "source_published_at, source_timezone, published_at_utc, next_exec_session_open_utc, "
                "next_exec_session_date, source_provider, source_record_id, source_url, "
                "raw_payload_reference, payload_sha256, processing_version, ingestion_status, document_metadata) "
                "VALUES "
                "(:fid_in, :in_eid, 'IN', 'XNSE', 'Change in Auditors', NULL, "
                "'Resignation of Statutory Auditor M/s Verifier & Co LLP due to governance concern.', "
                ":in_pub, 'Asia/Kolkata', :in_pub, :in_open, :in_date, 'nse_india', :in_rec, "
                "'https://nsearchives.nseindia.in/verif_in.pdf', :ref, :sha, 'v1', 'VERIFIED', NULL), "
                "(:fid_fut, :us_eid, 'US', 'XNAS', '8-K', :fut_acc, 'Future 8-K 4.02', "
                ":fut_pub, 'America/New_York', :fut_pub, :fut_open, :fut_date, 'sec_edgar', :fut_acc, "
                "'https://www.sec.gov/Archives/edgar/data/9999999/fut.htm', :ref, :sha, 'v1', 'VERIFIED', "
                "'{\"items\":\"4.02\",\"primary_text\":\"Item 4.02(a) Non-reliance.\"}')"
            ),
            {
                "fid_in": str(uuid4()),
                "in_eid": str(in_eid),
                "in_pub": in_filed_utc.replace(tzinfo=None),
                "in_open": in_mapped.next_exec_session_open_utc.replace(tzinfo=None),
                "in_date": in_mapped.next_exec_session_date,
                "in_rec": f"IN_AUD_{src_tag}",
                "fid_fut": str(uuid4()),
                "us_eid": str(us_eid),
                "fut_acc": future_acc,
                "fut_pub": future_filed_utc.replace(tzinfo=None),
                "fut_open": future_open_utc.replace(tzinfo=None),
                "fut_date": future_open_utc.date(),
                "ref": raw_ref,
                "sha": sha,
            },
        )

    try:
        with session_scope(test_url) as session:
            ctx_2022 = resolve_historical_us_entity(session, us_eid, datetime(2022, 5, 1, 12, 0, tzinfo=UTC))
            ctx_2024 = resolve_historical_us_entity(session, us_eid, datetime(2024, 5, 1, 12, 0, tzinfo=UTC))
            assert ctx_2022.ticker == "OLDUS"
            assert ctx_2024.ticker == "NEWUS"

            in_tkr_2022, _ = resolve_historical_entity_ticker(
                session, in_eid, datetime(2022, 5, 1, 12, 0, tzinfo=UTC)
            )
            in_tkr_2024, _ = resolve_historical_entity_ticker(
                session, in_eid, datetime(2024, 5, 1, 12, 0, tzinfo=UTC)
            )
            assert in_tkr_2022 == "OLDIN"
            assert in_tkr_2024 == "NEWIN"

            service = ForensicService(payload_store=store)
            summary_early = service.execute_and_persist(
                session,
                market="ALL",
                as_of_utc=datetime(2025, 8, 1, 0, 0, tzinfo=UTC),
                include_live_feeds=False,
                persist=True,
            )
            assert summary_early.flags_detected >= 1
            early_persisted_us = service.query_as_of(
                session,
                entity_id=us_eid,
                as_of_utc=datetime(2026, 12, 31, 0, 0, tzinfo=UTC),
            )
            assert all(r.source_record_id != future_acc for r in early_persisted_us)

            past_us_flag = Step1ForensicFlag(
                entity_id=us_eid,
                flag_type=FLAG_US_ACCOUNTING_RESTATEMENT,
                market="US",
                exchange="XNAS",
                rule_id=FLAG_US_ACCOUNTING_RESTATEMENT,
                rule_version="v1.0.0",
                category="RESTATEMENT",
                severity_score=Decimal("95.000000"),
                severity_level="CRITICAL",
                filed_at_utc=past_filed_utc,
                source_published_at=past_filed_utc,
                source_timezone="America/New_York",
                next_exec_session_open_utc=past_open_utc,
                source_ref=f"https://www.sec.gov/Archives/edgar/data/9999999/{past_acc}.htm",
                source_record_id=past_acc,
                source_provider="sec_edgar",
                payload_sha256=sha,
                evidence={"raw_payload_reference": raw_ref},
                evidence_summary="[US_ACCOUNTING_RESTATEMENT] Past Item 4.02",
                flag_status="ACTIVE",
            )
            future_us_flag = past_us_flag.model_copy(
                update={
                    "filed_at_utc": future_filed_utc,
                    "source_published_at": future_filed_utc,
                    "next_exec_session_open_utc": future_open_utc,
                    "source_ref": f"https://www.sec.gov/Archives/edgar/data/9999999/{future_acc}.htm",
                    "source_record_id": future_acc,
                    "evidence_summary": "[US_ACCOUNTING_RESTATEMENT] Future Item 4.02",
                }
            )

            upsert_step1_forensic_flags(session, [past_us_flag, future_us_flag], verified_at_utc=t_run1)

        with session_scope(test_url) as session:
            service = ForensicService(payload_store=store)
            early_q = service.query_as_of(
                session,
                entity_id=us_eid,
                as_of_utc=datetime(2025, 6, 1, 0, 0, tzinfo=UTC),
            )
            assert [r.source_record_id for r in early_q] == [past_acc]

            before_fut_open = service.query_as_of(
                session,
                entity_id=us_eid,
                as_of_utc=future_open_utc - timedelta(seconds=1),
            )
            assert all(r.source_record_id != future_acc for r in before_fut_open)

            at_fut_open = service.query_as_of(
                session,
                entity_id=us_eid,
                as_of_utc=future_open_utc,
            )
            assert {r.source_record_id for r in at_fut_open} == {past_acc, future_acc}

            upsert_step1_forensic_flags(session, [past_us_flag], verified_at_utc=t_run2)
            session.expire_all()
            rerun_rows = service.query_as_of(
                session,
                entity_id=us_eid,
                as_of_utc=past_open_utc,
            )
            assert len(rerun_rows) == 1
            assert ensure_utc(rerun_rows[0].first_detected_at) == t_run1
            assert ensure_utc(rerun_rows[0].last_verified_at) == t_run2

            in_rows_before = service.query_as_of(
                session,
                entity_id=in_eid,
                as_of_utc=in_mapped.next_exec_session_open_utc - timedelta(seconds=1),
            )
            assert in_rows_before == []
            in_rows_at = service.query_as_of(
                session,
                entity_id=in_eid,
                as_of_utc=in_mapped.next_exec_session_open_utc,
            )
            assert len(in_rows_at) == 1
            in_first = ensure_utc(in_rows_at[0].first_detected_at)

            service.execute_and_persist(
                session,
                market="IN",
                as_of_utc=datetime(2025, 8, 2, 0, 0, tzinfo=UTC),
                include_live_feeds=False,
                persist=True,
            )
            session.expire_all()
            in_rows_rerun = service.query_as_of(
                session,
                entity_id=in_eid,
                as_of_utc=in_mapped.next_exec_session_open_utc,
            )
            assert len(in_rows_rerun) == 1
            assert ensure_utc(in_rows_rerun[0].first_detected_at) == in_first
            assert ensure_utc(in_rows_rerun[0].last_verified_at) == datetime(2025, 8, 2, 0, 0, tzinfo=UTC)

            base_sbc_rule = get_default_registry().get_rule(FLAG_US_SBC_DILUTION)
            custom_rule = base_sbc_rule.model_copy(
                update={
                    "rule_version": custom_rule_ver,
                    "threshold_value": Decimal("0.500000"),
                    "parameters": {"sbc_to_ocf_threshold": 0.50, "yoy_diluted_share_growth_threshold": 0.05},
                    "valid_from": datetime(2018, 1, 1, tzinfo=UTC),
                    "valid_to": datetime(2020, 1, 1, tzinfo=UTC),
                }
            )
            custom_registry = ForensicRuleRegistry([custom_rule])
            sync_step1_rule_versions(session, custom_registry.rules)
            sbc_v1 = Step1ForensicFlag(
                entity_id=us_eid,
                flag_type=FLAG_US_SBC_DILUTION,
                market="US",
                exchange="XNAS",
                rule_id=FLAG_US_SBC_DILUTION,
                rule_version="v1.0.0",
                category="ACCRUALS_XBRL",
                severity_score=Decimal("75.000000"),
                severity_level="HIGH",
                metric_value=Decimal("0.300000"),
                threshold_value=Decimal("0.250000"),
                metric_unit="RATIO",
                filed_at_utc=past_filed_utc,
                source_published_at=past_filed_utc,
                source_timezone="America/New_York",
                next_exec_session_open_utc=past_open_utc,
                source_ref="https://data.sec.gov/api/xbrl/companyfacts/CIK0009999999.json",
                source_record_id=f"sbc_repro_{src_tag}",
                source_provider="sec_edgar",
                payload_sha256=sha,
                evidence={"raw_payload_reference": raw_ref},
                evidence_summary="[US_SBC_DILUTION] v1.0.0",
                flag_status="ACTIVE",
            )
            sbc_v2 = sbc_v1.model_copy(
                update={
                    "rule_version": custom_rule_ver,
                    "threshold_value": Decimal("0.500000"),
                    "severity_score": Decimal("0.000000"),
                    "severity_level": "LOW",
                    "flag_status": "CLEARED",
                    "evidence_summary": f"[US_SBC_DILUTION] {custom_rule_ver}",
                }
            )
            upsert_step1_forensic_flags(session, [sbc_v1, sbc_v2], verified_at_utc=t_run1)
            repro_rows = query_step1_flags_as_of(
                session,
                entity_id=us_eid,
                as_of_utc=past_open_utc,
                flag_type=FLAG_US_SBC_DILUTION,
            )
            assert {r.rule_version: r.flag_status for r in repro_rows} == {
                "v1.0.0": "ACTIVE",
                custom_rule_ver: "CLEARED",
            }

        with pytest.raises(IntegrityError), engine.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO forensic_flags "
                    "(flag_id, entity_id, flag_type, market, exchange, rule_id, rule_version, "
                    "detector_version, category, severity, severity_score, severity_level, "
                    "filed_at_utc, source_published_at, source_timezone, published_at_utc, "
                    "next_exec_session_open_utc, source_provider, source_record_id, source_ref, "
                    "evidence_summary, evidence_json, evidence, raw_payload_reference, "
                    "payload_sha256, flag_status) "
                    "VALUES (:fid, :eid, :ft, 'US', 'XNAS', :ft, 'v1.0.0', 'step1_v1.0.0', "
                    "'RESTATEMENT', 'CRITICAL', 95.0, 'CRITICAL', :filed, :filed, 'America/New_York', "
                    ":filed, :nxt, 'sec_edgar', :src_rec, 'ref', 'sum', '{}', '{}', :ref, :sha, 'ACTIVE')"
                ),
                {
                    "fid": str(uuid4()),
                    "eid": str(us_eid),
                    "ft": FLAG_US_ACCOUNTING_RESTATEMENT,
                    "filed": past_filed_utc.replace(tzinfo=None),
                    "nxt": past_open_utc.replace(tzinfo=None),
                    "src_rec": past_acc,
                    "ref": raw_ref,
                    "sha": sha,
                },
            )
    finally:
        with engine.begin() as conn:
            conn.execute(
                text("DELETE FROM forensic_flags WHERE entity_id IN (:u, :i)"),
                {"u": str(us_eid), "i": str(in_eid)},
            )
            conn.execute(
                text("DELETE FROM filings WHERE entity_id IN (:u, :i)"),
                {"u": str(us_eid), "i": str(in_eid)},
            )
            conn.execute(
                text("DELETE FROM security_identifiers WHERE entity_id IN (:u, :i)"),
                {"u": str(us_eid), "i": str(in_eid)},
            )
            conn.execute(
                text("DELETE FROM entities WHERE entity_id IN (:u, :i)"),
                {"u": str(us_eid), "i": str(in_eid)},
            )
            conn.execute(
                text("DELETE FROM forensic_rule_versions WHERE rule_version = :rv"),
                {"rv": custom_rule_ver},
            )
