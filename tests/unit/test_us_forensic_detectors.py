from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import httpx
import pytest

from pit_research.config import get_settings
from pit_research.db.temporal import OPEN_ENDED_VALID_TO
from pit_research.forensics.rules import (
    IN_FORENSIC_RULES,
    US_FORENSIC_RULES,
    get_default_forensic_rules,
)
from pit_research.forensics.us_detectors import (
    UsFilingInput,
    UsForensicWorker,
    detect_auditor_change_filings,
    detect_delisting_going_concern_filings,
    detect_form4_cluster,
    detect_late_filings,
    detect_restatement_filings,
    detect_xbrl_beneish_accruals,
)
from pit_research.ingestion.base import RawPayloadStore
from pit_research.ingestion.contracts import EntityTarget
from pit_research.phase2.contracts import BaseForensicWorker, ForensicRuleSpec


def _sample_target(ticker: str = "TESTUS", cik: str | None = "0001234567") -> EntityTarget:
    return EntityTarget(
        entity_id=uuid4(),
        market="US",
        exchange="XNAS",
        ticker=ticker,
        cik=cik,
        currency="USD",
        entity_type="EQUITY",
        status="ACTIVE",
    )


def _rule_by_id(rule_id: str) -> ForensicRuleSpec:
    for rule in get_default_forensic_rules("US"):
        if rule.rule_id == rule_id:
            return rule
    raise KeyError(rule_id)


def _make_filing(
    target: EntityTarget,
    filing_type: str,
    published_at_utc: datetime,
    next_exec_open_utc: datetime,
    accession: str,
    reporting_period_end: date | None = None,
    headline: str | None = None,
    document_metadata: dict[str, object] | None = None,
) -> UsFilingInput:
    return UsFilingInput(
        entity_id=target.entity_id,
        filing_id=uuid4(),
        exchange=target.exchange,
        filing_type=filing_type,
        accession_number=accession,
        headline=headline,
        reporting_period_end=reporting_period_end,
        source_published_at=published_at_utc,
        source_timezone="America/New_York",
        published_at_utc=published_at_utc,
        next_exec_session_open_utc=next_exec_open_utc,
        source_provider="sec_edgar",
        source_record_id=accession,
        raw_payload_reference=f"data/raw/sec_edgar/{accession}.json",
        payload_sha256="a" * 64,
        retrieved_at_utc=published_at_utc,
        document_metadata=dict(document_metadata or {}),
    )


def test_rules_catalog_and_protocol(tmp_path: Path) -> None:
    all_rules = get_default_forensic_rules()
    us_rules = get_default_forensic_rules("US")
    in_rules = get_default_forensic_rules("IN")

    assert len(all_rules) == len(US_FORENSIC_RULES) + len(IN_FORENSIC_RULES)
    assert len(us_rules) == len(US_FORENSIC_RULES)
    assert len(in_rules) == len(IN_FORENSIC_RULES)

    expected_us = {
        "US_SEC_NT_LATE_FILING": ("v1.0.0", "LATE_FILING", "HIGH"),
        "US_SEC_8K_RESTATEMENT_4_02": ("v1.0.0", "RESTATEMENT", "CRITICAL"),
        "US_SEC_8K_AUDITOR_CHANGE_4_01": ("v1.0.0", "AUDITOR", "HIGH"),
        "US_XBRL_BENEISH_ACCRUALS": ("v1.0.0", "ACCRUALS_XBRL", "HIGH"),
        "US_FORM4_INSIDER_SELL_CLUSTER": ("v1.0.0", "INSIDER_PLEDGE", "MEDIUM"),
    }
    by_id = {r.rule_id: r for r in us_rules}
    for rule_id, (ver, cat, sev) in expected_us.items():
        assert rule_id in by_id
        spec = by_id[rule_id]
        assert spec.rule_version == ver
        assert spec.category == cat
        assert spec.severity == sev
        assert spec.valid_from == datetime(2020, 1, 1, tzinfo=UTC)
        assert spec.valid_to == OPEN_ENDED_VALID_TO

    worker = UsForensicWorker(
        user_agent=get_settings().sec_user_agent,
        payload_store=RawPayloadStore(tmp_path),
    )
    assert isinstance(worker, BaseForensicWorker)


def test_detect_late_filings_nt_and_statutory_lag_with_cutoff() -> None:
    target = _sample_target()
    rule = _rule_by_id("US_SEC_NT_LATE_FILING")
    as_of = datetime(2024, 6, 1, 20, 0, tzinfo=UTC)

    filings = [
        _make_filing(
            target,
            "NT 10-K",
            datetime(2024, 3, 1, 21, 30, tzinfo=UTC),
            datetime(2024, 3, 4, 14, 30, tzinfo=UTC),
            "0001-24-000001",
            reporting_period_end=date(2023, 12, 31),
        ),
        _make_filing(
            target,
            "10-K",
            datetime(2024, 4, 15, 21, 0, tzinfo=UTC),
            datetime(2024, 4, 16, 13, 30, tzinfo=UTC),
            "0001-24-000002",
            reporting_period_end=date(2023, 12, 31),
        ),
        _make_filing(
            target,
            "10-Q",
            datetime(2024, 5, 1, 18, 0, tzinfo=UTC),
            datetime(2024, 5, 2, 13, 30, tzinfo=UTC),
            "0001-24-000003",
            reporting_period_end=date(2024, 3, 31),
        ),
        _make_filing(
            target,
            "10-K/A",
            datetime(2024, 5, 15, 18, 0, tzinfo=UTC),
            datetime(2024, 5, 16, 13, 30, tzinfo=UTC),
            "0001-24-000004",
            reporting_period_end=date(2023, 12, 31),
        ),
        _make_filing(
            target,
            "NT 10-Q",
            datetime(2024, 8, 10, 20, 0, tzinfo=UTC),
            datetime(2024, 8, 12, 13, 30, tzinfo=UTC),
            "0001-24-000005",
            reporting_period_end=date(2024, 6, 30),
        ),
    ]

    flags = detect_late_filings(target, filings, rule, as_of)
    assert [f.source_record_id for f in flags] == ["0001-24-000001", "0001-24-000002"]
    assert all(f.next_exec_session_open_utc >= f.published_at_utc for f in flags)
    assert flags[0].evidence_json["trigger_reason"] == "NT_FORM"
    assert flags[1].evidence_json["trigger_reason"] == "STATUTORY_LAG"
    assert flags[1].evidence_json["lag_days"] == 106


def test_detect_restatement_auditor_and_delisting_filings() -> None:
    target = _sample_target()
    as_of = datetime(2024, 12, 31, 23, 0, tzinfo=UTC)

    filings = [
        _make_filing(
            target,
            "8-K",
            datetime(2024, 2, 1, 22, 0, tzinfo=UTC),
            datetime(2024, 2, 2, 14, 30, tzinfo=UTC),
            "0002-24-000001",
            document_metadata={"items": ["4.02", "9.01"]},
        ),
        _make_filing(
            target,
            "10-K/A",
            datetime(2024, 3, 10, 20, 0, tzinfo=UTC),
            datetime(2024, 3, 11, 13, 30, tzinfo=UTC),
            "0002-24-000002",
            headline="Amendment No. 1 Restatement of Financial Statements",
            document_metadata={"items": ["restatement"]},
        ),
        _make_filing(
            target,
            "10-K/A",
            datetime(2024, 4, 25, 20, 0, tzinfo=UTC),
            datetime(2024, 4, 26, 13, 30, tzinfo=UTC),
            "0002-24-000003",
            headline="Part III Executive Compensation Information",
        ),
        _make_filing(
            target,
            "8-K",
            datetime(2024, 5, 5, 21, 0, tzinfo=UTC),
            datetime(2024, 5, 6, 13, 30, tzinfo=UTC),
            "0002-24-000004",
            document_metadata={"items": "4.01, 9.01"},
        ),
        _make_filing(
            target,
            "25-NSE",
            datetime(2024, 6, 1, 12, 0, tzinfo=UTC),
            datetime(2024, 6, 3, 13, 30, tzinfo=UTC),
            "0002-24-000005",
        ),
        _make_filing(
            target,
            "8-K",
            datetime(2024, 6, 2, 12, 0, tzinfo=UTC),
            datetime(2024, 6, 3, 13, 30, tzinfo=UTC),
            "0002-24-000006",
            document_metadata={"items": ["3.01"]},
        ),
    ]

    restatements = detect_restatement_filings(
        target, filings, _rule_by_id("US_SEC_8K_RESTATEMENT_4_02"), as_of
    )
    assert [f.source_record_id for f in restatements] == ["0002-24-000001", "0002-24-000002"]
    assert all(f.severity == "CRITICAL" and f.category == "RESTATEMENT" for f in restatements)

    auditors = detect_auditor_change_filings(
        target, filings, _rule_by_id("US_SEC_8K_AUDITOR_CHANGE_4_01"), as_of
    )
    assert [f.source_record_id for f in auditors] == ["0002-24-000004"]
    assert auditors[0].severity == "HIGH"

    delistings = detect_delisting_going_concern_filings(
        target, filings, _rule_by_id("US_SEC_DELISTING_GOING_CONCERN"), as_of
    )
    assert [f.source_record_id for f in delistings] == ["0002-24-000005", "0002-24-000006"]
    assert all(f.severity == "CRITICAL" for f in delistings)


def test_detect_form4_cluster_sliding_window_and_no_lookahead() -> None:
    target = _sample_target()
    rule = _rule_by_id("US_FORM4_INSIDER_SELL_CLUSTER")

    filings = [
        _make_filing(
            target,
            "4",
            datetime(2024, 1, 2, 21, 0, tzinfo=UTC),
            datetime(2024, 1, 3, 14, 30, tzinfo=UTC),
            "0004-24-000001",
        ),
        _make_filing(
            target,
            "4",
            datetime(2024, 1, 10, 21, 0, tzinfo=UTC),
            datetime(2024, 1, 11, 14, 30, tzinfo=UTC),
            "0004-24-000002",
        ),
        _make_filing(
            target,
            "4",
            datetime(2024, 1, 20, 21, 0, tzinfo=UTC),
            datetime(2024, 1, 22, 14, 30, tzinfo=UTC),
            "0004-24-000003",
        ),
    ]

    before_third = detect_form4_cluster(target, filings, rule, datetime(2024, 1, 19, 23, 0, tzinfo=UTC))
    assert before_third == []

    at_third = detect_form4_cluster(target, filings, rule, datetime(2024, 1, 20, 22, 0, tzinfo=UTC))
    assert len(at_third) == 1
    assert at_third[0].score == Decimal("3.000000")
    assert at_third[0].published_at_utc == datetime(2024, 1, 20, 21, 0, tzinfo=UTC)
    assert at_third[0].next_exec_session_open_utc == datetime(2024, 1, 22, 14, 30, tzinfo=UTC)
    assert at_third[0].next_exec_session_open_utc >= at_third[0].published_at_utc


def test_xbrl_filed_date_pit_anchoring_vs_end_date_rejection() -> None:
    target = _sample_target()
    rule = _rule_by_id("US_XBRL_BENEISH_ACCRUALS")

    companyfacts = {
        "cik": 1234567,
        "facts": {
            "us-gaap": {
                "NetIncomeLoss": {
                    "units": {
                        "USD": [
                            {
                                "start": "2023-01-01",
                                "end": "2023-12-31",
                                "val": 300_000_000,
                                "accn": "0001234567-24-000010",
                                "fp": "FY",
                                "form": "10-K",
                                "filed": "2024-02-15",
                            }
                        ]
                    }
                },
                "NetCashProvidedByUsedInOperatingActivities": {
                    "units": {
                        "USD": [
                            {
                                "start": "2023-01-01",
                                "end": "2023-12-31",
                                "val": 50_000_000,
                                "accn": "0001234567-24-000010",
                                "fp": "FY",
                                "form": "10-K",
                                "filed": "2024-02-15",
                            }
                        ]
                    }
                },
                "Assets": {
                    "units": {
                        "USD": [
                            {
                                "end": "2022-12-31",
                                "val": 900_000_000,
                                "accn": "0001234567-23-000010",
                                "fp": "FY",
                                "form": "10-K",
                                "filed": "2023-02-15",
                            },
                            {
                                "end": "2023-12-31",
                                "val": 1_100_000_000,
                                "accn": "0001234567-24-000010",
                                "fp": "FY",
                                "form": "10-K",
                                "filed": "2024-02-15",
                            },
                        ]
                    }
                },
            }
        },
    }

    flags_between_end_and_filed, _ = detect_xbrl_beneish_accruals(
        target=target,
        companyfacts_payload=companyfacts,
        rule=rule,
        as_of_utc=datetime(2024, 1, 20, 12, 0, tzinfo=UTC),
        raw_payload_reference="data/raw/cf.json",
        payload_sha256="b" * 64,
        retrieved_at_utc=datetime(2024, 1, 20, 12, 0, tzinfo=UTC),
    )
    assert len(flags_between_end_and_filed) == 1
    assert flags_between_end_and_filed[0].detection_status == "INDETERMINATE_MISSING_DATA"

    flags_after_filed, _ = detect_xbrl_beneish_accruals(
        target=target,
        companyfacts_payload=companyfacts,
        rule=rule,
        as_of_utc=datetime(2024, 2, 20, 12, 0, tzinfo=UTC),
        raw_payload_reference="data/raw/cf.json",
        payload_sha256="b" * 64,
        retrieved_at_utc=datetime(2024, 2, 20, 12, 0, tzinfo=UTC),
    )
    assert len(flags_after_filed) == 1
    flag = flags_after_filed[0]
    assert flag.detection_status == "TRIGGERED"
    assert flag.reporting_period_end == date(2023, 12, 31)
    assert flag.published_at_utc.date() == date(2024, 2, 15)
    assert flag.next_exec_session_open_utc > flag.published_at_utc
    assert flag.score == Decimal("0.250000")
    assert flag.evidence_json["triggered_components"] == ["TOTAL_ACCRUALS"]


def test_xbrl_rejects_facts_without_filed_date_and_emits_indeterminate() -> None:
    target = _sample_target()
    rule = _rule_by_id("US_XBRL_BENEISH_ACCRUALS")

    no_filed_payload = {
        "cik": 1234567,
        "facts": {
            "us-gaap": {
                "NetIncomeLoss": {
                    "units": {"USD": [{"start": "2023-01-01", "end": "2023-12-31", "val": 500, "frame": "CY2023"}]}
                },
                "NetCashProvidedByUsedInOperatingActivities": {
                    "units": {"USD": [{"start": "2023-01-01", "end": "2023-12-31", "val": 100, "frame": "CY2023"}]}
                },
                "Assets": {"units": {"USD": [{"end": "2023-12-31", "val": 1000, "frame": "CY2023Q4I"}]}},
            }
        },
    }

    flags, _ = detect_xbrl_beneish_accruals(
        target=target,
        companyfacts_payload=no_filed_payload,
        rule=rule,
        as_of_utc=datetime(2024, 6, 1, 12, 0, tzinfo=UTC),
        raw_payload_reference="data/raw/no_filed.json",
        payload_sha256="c" * 64,
        retrieved_at_utc=datetime(2024, 6, 1, 12, 0, tzinfo=UTC),
    )
    assert len(flags) == 1
    assert flags[0].detection_status == "INDETERMINATE_MISSING_DATA"
    assert flags[0].next_exec_session_open_utc >= flags[0].published_at_utc


def test_worker_handles_missing_xbrl_404_and_naive_datetime_rejection(tmp_path: Path) -> None:
    target = _sample_target(ticker="NOXBRL", cik="0009999999")
    seen_ua: list[str] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        seen_ua.append(request.headers.get("User-Agent", ""))
        if "submissions" in str(request.url):
            return httpx.Response(
                200,
                json={
                    "cik": "0009999999",
                    "name": "No XBRL Corp",
                    "filings": {
                        "recent": {
                            "accessionNumber": ["0009999999-24-000001"],
                            "acceptanceDateTime": ["2024-05-10T21:15:00.000Z"],
                            "filingDate": ["2024-05-10"],
                            "reportDate": ["2024-03-31"],
                            "form": ["8-K"],
                            "items": [["4.01"]],
                            "primaryDocument": ["f8k.htm"],
                            "primaryDocDescription": ["FORM 8-K"],
                            "isXBRL": [0],
                            "isInlineXBRL": [0],
                            "isXBRLNumeric": [0],
                            "size": [1234],
                            "fileNumber": ["001-00001"],
                            "filmNumber": ["24000001"],
                            "core_type": ["8-K"],
                        },
                        "files": [],
                    },
                },
            )
        return httpx.Response(404)

    client = httpx.Client(transport=httpx.MockTransport(_handler))
    ua = get_settings().sec_user_agent
    worker = UsForensicWorker(
        user_agent=ua,
        payload_store=RawPayloadStore(tmp_path),
        http_client=client,
        fetch_live_submissions=True,
        fetch_xbrl=True,
    )

    with pytest.raises(ValueError, match="Naive datetime"):
        worker.detect_for_entity(
            target=target,
            rules=get_default_forensic_rules("US"),
            as_of_utc=datetime(2024, 6, 1, 12, 0),
        )

    result = worker.detect_for_entity(
        target=target,
        rules=get_default_forensic_rules("US"),
        as_of_utc=datetime(2024, 6, 1, 12, 0, tzinfo=UTC),
    )
    assert all(h == ua for h in seen_ua)
    assert result.entities_evaluated == 1
    assert result.flags_triggered == 1
    assert result.flags_indeterminate == 1
    assert len(result.candidates) == 2
    assert {c.rule_id for c in result.candidates} == {
        "US_SEC_8K_AUDITOR_CHANGE_4_01",
        "US_XBRL_BENEISH_ACCRUALS",
    }
    assert all(c.next_exec_session_open_utc >= c.published_at_utc for c in result.candidates)


def test_xbrl_leverage_and_receivables_jump_and_sparse_form4_no_trigger() -> None:
    target = _sample_target(ticker="LEVJUMP", cik="0001112223")
    xbrl_rule = _rule_by_id("US_XBRL_BENEISH_ACCRUALS")
    form4_rule = _rule_by_id("US_FORM4_INSIDER_SELL_CLUSTER")

    companyfacts = {
        "cik": 1112223,
        "facts": {
            "us-gaap": {
                "NetIncomeLoss": {
                    "units": {
                        "USD": [
                            {
                                "start": "2023-01-01",
                                "end": "2023-12-31",
                                "val": 50_000_000,
                                "accn": "0001112223-24-000010",
                                "fp": "FY",
                                "form": "10-K",
                                "filed": "2024-02-20",
                            }
                        ]
                    }
                },
                "NetCashProvidedByUsedInOperatingActivities": {
                    "units": {
                        "USD": [
                            {
                                "start": "2023-01-01",
                                "end": "2023-12-31",
                                "val": 45_000_000,
                                "accn": "0001112223-24-000010",
                                "fp": "FY",
                                "form": "10-K",
                                "filed": "2024-02-20",
                            }
                        ]
                    }
                },
                "Assets": {
                    "units": {
                        "USD": [
                            {
                                "end": "2022-12-31",
                                "val": 1_000_000_000,
                                "accn": "0001112223-23-000010",
                                "fp": "FY",
                                "form": "10-K",
                                "filed": "2023-02-20",
                            },
                            {
                                "end": "2023-12-31",
                                "val": 1_000_000_000,
                                "accn": "0001112223-24-000010",
                                "fp": "FY",
                                "form": "10-K",
                                "filed": "2024-02-20",
                            },
                        ]
                    }
                },
                "LongTermDebtNoncurrent": {
                    "units": {
                        "USD": [
                            {
                                "end": "2022-12-31",
                                "val": 100_000_000,
                                "accn": "0001112223-23-000010",
                                "fp": "FY",
                                "form": "10-K",
                                "filed": "2023-02-20",
                            },
                            {
                                "end": "2023-12-31",
                                "val": 350_000_000,
                                "accn": "0001112223-24-000010",
                                "fp": "FY",
                                "form": "10-K",
                                "filed": "2024-02-20",
                            },
                        ]
                    }
                },
                "AccountsReceivableNetCurrent": {
                    "units": {
                        "USD": [
                            {
                                "end": "2022-12-31",
                                "val": 50_000_000,
                                "accn": "0001112223-23-000010",
                                "fp": "FY",
                                "form": "10-K",
                                "filed": "2023-02-20",
                            },
                            {
                                "end": "2023-12-31",
                                "val": 150_000_000,
                                "accn": "0001112223-24-000010",
                                "fp": "FY",
                                "form": "10-K",
                                "filed": "2024-02-20",
                            },
                        ]
                    }
                },
            }
        },
    }

    flags, _ = detect_xbrl_beneish_accruals(
        target=target,
        companyfacts_payload=companyfacts,
        rule=xbrl_rule,
        as_of_utc=datetime(2024, 3, 1, 12, 0, tzinfo=UTC),
        raw_payload_reference="data/raw/lev.json",
        payload_sha256="d" * 64,
        retrieved_at_utc=datetime(2024, 3, 1, 12, 0, tzinfo=UTC),
    )
    assert len(flags) == 1
    assert flags[0].detection_status == "TRIGGERED"
    assert set(flags[0].evidence_json["triggered_components"]) == {
        "LEVERAGE_JUMP",
        "RECEIVABLES_ASSETS_JUMP",
    }
    assert flags[0].next_exec_session_open_utc >= flags[0].published_at_utc

    sparse_form4 = [
        _make_filing(
            target,
            "4",
            datetime(2024, 1, 2, 21, 0, tzinfo=UTC),
            datetime(2024, 1, 3, 14, 30, tzinfo=UTC),
            "0004-24-000101",
        ),
        _make_filing(
            target,
            "4",
            datetime(2024, 1, 25, 21, 0, tzinfo=UTC),
            datetime(2024, 1, 26, 14, 30, tzinfo=UTC),
            "0004-24-000102",
        ),
        _make_filing(
            target,
            "4",
            datetime(2024, 2, 20, 21, 0, tzinfo=UTC),
            datetime(2024, 2, 21, 14, 30, tzinfo=UTC),
            "0004-24-000103",
        ),
    ]
    assert detect_form4_cluster(target, sparse_form4, form4_rule, datetime(2024, 3, 1, 12, 0, tzinfo=UTC)) == []
