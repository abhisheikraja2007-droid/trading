from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID, uuid4

import pytest
from pydantic import ValidationError
from sqlalchemy import delete, text
from sqlalchemy.exc import IntegrityError, OperationalError

from macro.exposure_service import (
    ExposureHypothesisCandidate,
    parse_sec_geography_report_html,
    query_exposures_as_of,
    select_geography_report_filename,
    upsert_exposure_hypothesis,
)
from macro.factor_registry import sync_macro_factor_registry
from pit_research.config import get_settings
from pit_research.db.engine import session_scope
from pit_research.db.models import Entity, EntityMacroExposure
from pit_research.db.temporal import OPEN_ENDED_VALID_TO


def _create_isolated_entity(session, *, legal_name: str, country: str) -> UUID:
    eid = uuid4()
    session.add(
        Entity(
            entity_id=eid,
            entity_type="EQUITY",
            primary_country=country,
            legal_name=legal_name,
            country=country,
            status="ACTIVE",
            source_provider="test_suite",
            source_record_id=f"test_ent_{eid}",
            raw_payload_ref="test://entity",
            processing_version="test_v1",
        )
    )
    session.flush()
    return eid


def test_exposure_hypothesis_pydantic_validates_sign_and_revenue_share() -> None:
    eid = uuid4()
    t0 = datetime(2025, 1, 10, 14, 30, tzinfo=UTC)
    with pytest.raises(ValidationError):
        ExposureHypothesisCandidate(
            entity_id=eid,
            factor_code="BRENT_CRUDE",
            exposure_category="COST",
            valid_from=t0,
            expected_sign=2,
            hypothesis_description="Invalid expected sign.",
            evidence_source_ref="test:1",
            evidence_published_at_utc=t0,
        )

    with pytest.raises(ValidationError):
        ExposureHypothesisCandidate(
            entity_id=eid,
            factor_code="US_REVENUE_GEO_SHARE",
            exposure_category="GEOGRAPHY",
            valid_from=t0,
            expected_sign=1,
            revenue_share_pct=Decimal("105.50"),
            hypothesis_description="Invalid revenue share percentage.",
            evidence_source_ref="test:2",
            evidence_published_at_utc=t0,
        )

    with pytest.raises(ValidationError):
        ExposureHypothesisCandidate(
            entity_id=eid,
            factor_code="BRENT_CRUDE",
            exposure_category="COST",
            valid_from=t0,
            valid_to=t0,
            expected_sign=-1,
            hypothesis_description="Zero-length interval.",
            evidence_source_ref="test:3",
            evidence_published_at_utc=t0,
        )


def test_sec_filing_summary_and_geography_html_parser() -> None:
    summary_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <FilingSummary>
      <MyReports>
        <Report>
          <ShortName>Geographic Information (Parenthetical)</ShortName>
          <HtmlFileName>R44.htm</HtmlFileName>
        </Report>
        <Report>
          <ShortName>Disaggregated Revenue and Net Sales by Geography (Details)</ShortName>
          <HtmlFileName>R38.htm</HtmlFileName>
        </Report>
      </MyReports>
    </FilingSummary>
    """
    filename, short_name = select_geography_report_filename(summary_xml)
    assert filename == "R38.htm"
    assert short_name is not None and "Geography" in short_name

    html_table = """
    <html><body><table>
      <tr><th colspan="2">Disaggregated Revenue (USD in Millions) - December 31, 2025</th></tr>
      <tr><td>United States</td><td>125,000</td></tr>
      <tr><td>Europe</td><td>65,000</td></tr>
      <tr><td>Rest of World</td><td>60,000</td></tr>
      <tr><td>Total Net Sales</td><td>250,000</td></tr>
    </table></body></html>
    """
    pub = datetime(2026, 2, 1, 21, 15, tzinfo=UTC)
    parsed = parse_sec_geography_report_html(
        html_table,
        source_ref="https://www.sec.gov/Archives/test/R38.htm",
        published_at_utc=pub,
        target_region="US",
    )
    assert parsed is not None
    assert parsed.revenue_share_pct == Decimal("50.0000")
    assert parsed.reported_currency == "USD"
    assert parsed.normalization_method == "MILLIONS_TO_RATIO_PCT"
    assert parsed.published_at_utc == pub

    xbrl_html = """
    <html><body><table>
      <tr><th>Segment Information and Geographic Data - USD ($) $ in Millions</th><th>12 Months Ended</th></tr>
      <tr><th></th><th>Sep. 26, 2026</th></tr>
      <tr><td>Segment Reporting [Line Items]</td><td></td></tr>
      <tr><td>Net sales</td><td>$ 478,834</td></tr>
      <tr><td>U.S.</td><td></td></tr>
      <tr><td>Segment Reporting [Line Items]</td><td></td></tr>
      <tr><td>Net sales</td><td>167,746</td></tr>
    </table></body></html>
    """
    xbrl_parsed = parse_sec_geography_report_html(
        xbrl_html,
        source_ref="https://www.sec.gov/Archives/test/R78.htm",
        published_at_utc=pub,
        target_region="US",
    )
    assert xbrl_parsed is not None
    assert xbrl_parsed.revenue_share_pct == Decimal("35.0322")


@pytest.mark.integration
def test_mariadb_temporal_overlap_sentinel_and_constraints() -> None:
    test_url = get_settings().test_database_url
    eid: UUID | None = None
    try:
        with session_scope(test_url) as session:
            sync_macro_factor_registry(session)
            eid = _create_isolated_entity(session, legal_name="Macro Temporal Test Corp", country="US")

            t0 = datetime(2024, 1, 15, 14, 30, tzinfo=UTC)
            t1 = datetime(2025, 1, 15, 14, 30, tzinfo=UTC)
            t_overlap = datetime(2024, 6, 1, 14, 30, tzinfo=UTC)

            exp1 = uuid4()
            session.add(
                EntityMacroExposure(
                    exposure_id=exp1,
                    entity_id=eid,
                    factor_code="BRENT_CRUDE",
                    exposure_category="COST",
                    valid_from=t0,
                    valid_to=OPEN_ENDED_VALID_TO,
                    expected_sign=-1,
                    revenue_share_pct=None,
                    exposure_weight=Decimal("0.500000"),
                    hypothesis_description="Initial open-ended exposure.",
                    evidence_source_ref="sec_edgar:acc_1",
                    evidence_published_at_utc=t0,
                    hypothesis_status="PENDING",
                    rule_version="test_v1",
                )
            )
            session.flush()

            fetched = session.get(EntityMacroExposure, exp1)
            assert fetched is not None
            assert fetched.valid_to.replace(tzinfo=UTC) == OPEN_ENDED_VALID_TO

            with pytest.raises(IntegrityError), session.begin_nested():
                session.add(
                    EntityMacroExposure(
                        exposure_id=uuid4(),
                        entity_id=eid,
                        factor_code="BRENT_CRUDE",
                        exposure_category="COST",
                        valid_from=t_overlap,
                        valid_to=OPEN_ENDED_VALID_TO,
                        expected_sign=-1,
                        hypothesis_description="Overlapping period must fail WITHOUT OVERLAPS.",
                        evidence_source_ref="sec_edgar:acc_overlap",
                        evidence_published_at_utc=t_overlap,
                        hypothesis_status="PENDING",
                        rule_version="test_v1",
                    )
                )
                session.flush()

            with pytest.raises((IntegrityError, OperationalError)), session.begin_nested():
                session.execute(
                    text(
                        "INSERT INTO entity_macro_exposure "
                        "(exposure_id, entity_id, factor_code, exposure_category, valid_from, valid_to, "
                        "expected_sign, revenue_share_pct, hypothesis_description, evidence_source_ref, "
                        "evidence_published_at_utc, hypothesis_status, rule_version) "
                        "VALUES (:id, :eid, 'USD_INR', 'CURRENCY', :vf, :vt, 2, 10.0, 'Bad sign', "
                        "'ref', :vf, 'PENDING', 'test_v1')"
                    ),
                    {"id": str(uuid4()), "eid": str(eid), "vf": t0, "vt": OPEN_ENDED_VALID_TO},
                )

            with pytest.raises((IntegrityError, OperationalError)), session.begin_nested():
                session.execute(
                    text(
                        "INSERT INTO entity_macro_exposure "
                        "(exposure_id, entity_id, factor_code, exposure_category, valid_from, valid_to, "
                        "expected_sign, revenue_share_pct, hypothesis_description, evidence_source_ref, "
                        "evidence_published_at_utc, hypothesis_status, rule_version) "
                        "VALUES (:id, :eid, 'US_REVENUE_GEO_SHARE', 'GEOGRAPHY', :vf, :vt, 1, 125.0, "
                        "'Bad rev share', 'ref', :vf, 'PENDING', 'test_v1')"
                    ),
                    {"id": str(uuid4()), "eid": str(eid), "vf": t0, "vt": OPEN_ENDED_VALID_TO},
                )

            cand2 = ExposureHypothesisCandidate(
                entity_id=eid,
                factor_code="BRENT_CRUDE",
                exposure_category="REVENUE",
                valid_from=t1,
                expected_sign=1,
                revenue_share_pct=Decimal("42.5000"),
                hypothesis_description="Contiguous regime shift closes open-ended period automatically.",
                evidence_source_ref="sec_edgar:acc_2",
                evidence_published_at_utc=t1,
                hypothesis_status="PENDING",
            )
            upsert_exposure_hypothesis(session, cand2)

            at_mid = query_exposures_as_of(
                session,
                as_of_utc=datetime(2024, 9, 1, 0, 0, tzinfo=UTC),
                entity_id=eid,
                factor_code="BRENT_CRUDE",
            )
            assert len(at_mid) == 1
            assert at_mid[0].expected_sign == -1
            assert at_mid[0].valid_to.replace(tzinfo=UTC) == t1

            at_after = query_exposures_as_of(
                session,
                as_of_utc=datetime(2025, 2, 1, 0, 0, tzinfo=UTC),
                entity_id=eid,
                factor_code="BRENT_CRUDE",
            )
            assert len(at_after) == 1
            assert at_after[0].expected_sign == 1
            assert at_after[0].revenue_share_pct == Decimal("42.5000")
            assert at_after[0].valid_to.replace(tzinfo=UTC) == OPEN_ENDED_VALID_TO

            cand1_rerun = ExposureHypothesisCandidate(
                entity_id=eid,
                factor_code="BRENT_CRUDE",
                exposure_category="COST",
                valid_from=t0,
                expected_sign=-1,
                hypothesis_description="Re-ingested closed interval must stay bounded by t1.",
                evidence_source_ref="sec_edgar:acc_1",
                evidence_published_at_utc=t0,
                hypothesis_status="PENDING",
            )
            upsert_exposure_hypothesis(session, cand1_rerun)
            upsert_exposure_hypothesis(session, cand2)

            at_mid_after = query_exposures_as_of(
                session,
                as_of_utc=datetime(2024, 9, 1, 0, 0, tzinfo=UTC),
                entity_id=eid,
                factor_code="BRENT_CRUDE",
            )
            assert len(at_mid_after) == 1
            assert at_mid_after[0].valid_to.replace(tzinfo=UTC) == t1
    finally:
        if eid is not None:
            with session_scope(test_url) as session:
                session.execute(delete(EntityMacroExposure).where(EntityMacroExposure.entity_id == eid))
                session.execute(delete(Entity).where(Entity.entity_id == eid))
