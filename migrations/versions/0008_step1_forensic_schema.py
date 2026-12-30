"""add step 1 forensic schema columns, constraints, and indexes

Revision ID: 0008_step1_forensics
Revises: 0007_phase2_core
Create Date: 2026-12-30 09:20:00+00:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import mysql

revision: str = "0008_step1_forensics"
down_revision: str | Sequence[str] | None = "0007_phase2_core"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    dt6 = mysql.DATETIME(fsp=6)
    utc_now = sa.text("UTC_TIMESTAMP(6)")

    op.add_column(
        "forensic_rule_versions",
        sa.Column("flag_type", sa.String(64), nullable=False, server_default=""),
    )
    op.add_column(
        "forensic_rule_versions",
        sa.Column("detector_version", sa.String(32), nullable=False, server_default="phase2_v1.0.0"),
    )
    op.add_column(
        "forensic_rule_versions",
        sa.Column("threshold_value", sa.Numeric(18, 6), nullable=True),
    )
    op.add_column(
        "forensic_rule_versions",
        sa.Column("metric_unit", sa.String(32), nullable=True),
    )
    op.execute(
        "UPDATE forensic_rule_versions SET flag_type = rule_id WHERE flag_type = ''"
    )

    op.add_column(
        "forensic_flags",
        sa.Column("flag_type", sa.String(64), nullable=False, server_default=""),
    )
    op.add_column(
        "forensic_flags",
        sa.Column("severity_score", sa.Numeric(12, 6), nullable=False, server_default="0.000000"),
    )
    op.add_column(
        "forensic_flags",
        sa.Column("severity_level", sa.String(16), nullable=False, server_default="LOW"),
    )
    op.add_column(
        "forensic_flags",
        sa.Column("metric_value", sa.Numeric(18, 6), nullable=True),
    )
    op.add_column(
        "forensic_flags",
        sa.Column("threshold_value", sa.Numeric(18, 6), nullable=True),
    )
    op.add_column(
        "forensic_flags",
        sa.Column("metric_unit", sa.String(32), nullable=True),
    )
    op.add_column(
        "forensic_flags",
        sa.Column(
            "filed_at_utc",
            dt6,
            nullable=False,
            server_default=sa.text("'1970-01-01 00:00:00.000000'"),
        ),
    )
    op.add_column(
        "forensic_flags",
        sa.Column("source_ref", sa.String(512), nullable=False, server_default=""),
    )
    op.add_column(
        "forensic_flags",
        sa.Column("evidence", sa.JSON(), nullable=False, server_default=sa.text("('{}')")),
    )
    op.add_column(
        "forensic_flags",
        sa.Column("detector_version", sa.String(32), nullable=False, server_default="phase2_v1.0.0"),
    )
    op.add_column(
        "forensic_flags",
        sa.Column("first_detected_at", dt6, nullable=False, server_default=utc_now),
    )
    op.add_column(
        "forensic_flags",
        sa.Column("last_verified_at", dt6, nullable=False, server_default=utc_now),
    )
    op.add_column(
        "forensic_flags",
        sa.Column("flag_status", sa.String(32), nullable=False, server_default="ACTIVE"),
    )

    op.execute(
        """
        UPDATE forensic_flags
        SET flag_type = rule_id,
            severity_score = COALESCE(score, 0.000000),
            severity_level = severity,
            filed_at_utc = published_at_utc,
            source_ref = LEFT(raw_payload_reference, 512),
            evidence = evidence_json,
            first_detected_at = retrieved_at_utc,
            last_verified_at = retrieved_at_utc,
            flag_status = CASE detection_status
                WHEN 'TRIGGERED' THEN 'ACTIVE'
                WHEN 'INDETERMINATE_MISSING_DATA' THEN 'INDETERMINATE'
                WHEN 'CLEARED' THEN 'CLEARED'
                ELSE 'ACTIVE'
            END
        """
    )

    op.create_check_constraint(
        "ck_ff_flag_status",
        "forensic_flags",
        "flag_status IN ('ACTIVE', 'INDETERMINATE', 'CLEARED', 'SUPERSEDED', 'SOURCE_UNAVAILABLE')",
    )
    op.create_check_constraint(
        "ck_ff_severity_level",
        "forensic_flags",
        "severity_level IN ('LOW', 'MEDIUM', 'HIGH', 'CRITICAL')",
    )
    op.create_check_constraint(
        "ck_ff_severity_score",
        "forensic_flags",
        "severity_score >= 0",
    )
    op.create_check_constraint(
        "ck_ff_no_lookahead_filed",
        "forensic_flags",
        "next_exec_session_open_utc >= filed_at_utc",
    )

    op.create_index("ix_ff_entity_time", "forensic_flags", ["entity_id", "next_exec_session_open_utc"])
    op.create_index("ix_ff_market_type", "forensic_flags", ["market", "flag_type"])
    op.create_unique_constraint(
        "uq_ff_source_step1",
        "forensic_flags",
        ["entity_id", "flag_type", "rule_version", "source_provider", "source_record_id"],
    )

    op.execute(
        """
        CREATE TRIGGER trg_ff_legacy_defaults_bi
        BEFORE INSERT ON forensic_flags
        FOR EACH ROW
        BEGIN
            IF NEW.flag_type = '' THEN
                SET NEW.flag_type = NEW.rule_id;
            END IF;
            IF NEW.filed_at_utc = '1970-01-01 00:00:00.000000' THEN
                SET NEW.filed_at_utc = NEW.published_at_utc;
            END IF;
            IF NEW.source_ref = '' THEN
                SET NEW.source_ref = LEFT(NEW.raw_payload_reference, 512);
            END IF;
            IF NEW.severity_level = 'LOW' AND NEW.severity != 'LOW' AND NEW.detector_version = 'phase2_v1.0.0' THEN
                SET NEW.severity_level = NEW.severity;
            END IF;
            IF NEW.severity_score = 0.000000 AND NEW.score IS NOT NULL AND NEW.detector_version = 'phase2_v1.0.0' THEN
                SET NEW.severity_score = NEW.score;
            END IF;
            IF JSON_LENGTH(NEW.evidence) = 0
                AND JSON_LENGTH(NEW.evidence_json) > 0
                AND NEW.detector_version = 'phase2_v1.0.0' THEN
                SET NEW.evidence = NEW.evidence_json;
            END IF;
        END
        """
    )


def downgrade() -> None:
    op.execute("DROP TRIGGER IF EXISTS trg_ff_legacy_defaults_bi")

    op.drop_constraint("uq_ff_source_step1", "forensic_flags", type_="unique")
    op.drop_index("ix_ff_market_type", table_name="forensic_flags")
    op.drop_index("ix_ff_entity_time", table_name="forensic_flags")

    op.drop_constraint("ck_ff_no_lookahead_filed", "forensic_flags", type_="check")
    op.drop_constraint("ck_ff_severity_score", "forensic_flags", type_="check")
    op.drop_constraint("ck_ff_severity_level", "forensic_flags", type_="check")
    op.drop_constraint("ck_ff_flag_status", "forensic_flags", type_="check")

    for col_name in (
        "flag_status",
        "last_verified_at",
        "first_detected_at",
        "detector_version",
        "evidence",
        "source_ref",
        "filed_at_utc",
        "metric_unit",
        "threshold_value",
        "metric_value",
        "severity_level",
        "severity_score",
        "flag_type",
    ):
        op.drop_column("forensic_flags", col_name)

    for col_name in (
        "metric_unit",
        "threshold_value",
        "detector_version",
        "flag_type",
    ):
        op.drop_column("forensic_rule_versions", col_name)
