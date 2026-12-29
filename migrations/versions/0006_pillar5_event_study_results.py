"""create event_study_results table for pillar 5

Revision ID: 0006_pillar5_event_study_results
Revises: 0005_pillar4_ingestion_audit
Create Date: 2026-12-30 03:05:00+00:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import mysql

revision: str = "0006_pillar5_event_study_results"
down_revision: str | Sequence[str] | None = "0005_pillar4_ingestion_audit"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    dt6 = mysql.DATETIME(fsp=6)
    utc_now = sa.text("UTC_TIMESTAMP(6)")

    op.create_table(
        "event_study_results",
        sa.Column("result_id", sa.CHAR(36), primary_key=True),
        sa.Column(
            "event_id",
            sa.CHAR(36),
            sa.ForeignKey("filings.filing_id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "entity_id",
            sa.CHAR(36),
            sa.ForeignKey("entities.entity_id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("exchange", sa.String(16), nullable=False),
        sa.Column("event_anchor_utc", dt6, nullable=False),
        sa.Column("benchmark_id", sa.String(64), nullable=False),
        sa.Column("sector_benchmark_id", sa.String(64), nullable=True),
        sa.Column("horizon_days", sa.Integer(), nullable=False),
        sa.Column("market_adjusted_ar", sa.Numeric(18, 8), nullable=True),
        sa.Column("sector_adjusted_ar", sa.Numeric(18, 8), nullable=True),
        sa.Column("market_car", sa.Numeric(18, 8), nullable=True),
        sa.Column("sector_car", sa.Numeric(18, 8), nullable=True),
        sa.Column("market_bhar", sa.Numeric(18, 8), nullable=True),
        sa.Column("sector_bhar", sa.Numeric(18, 8), nullable=True),
        sa.Column("delisted_in_window", sa.Boolean(), nullable=False, server_default=sa.text("0")),
        sa.Column("suspended_in_window", sa.Boolean(), nullable=False, server_default=sa.text("0")),
        sa.Column("missing_price_data", sa.Boolean(), nullable=False, server_default=sa.text("0")),
        sa.Column("missing_benchmark_data", sa.Boolean(), nullable=False, server_default=sa.text("0")),
        sa.Column("corporate_action_in_window", sa.Boolean(), nullable=False, server_default=sa.text("0")),
        sa.Column("result_status", sa.String(32), nullable=False),
        sa.Column("data_quality_flags", sa.JSON(), nullable=False),
        sa.Column("calculation_version", sa.String(32), nullable=False),
        sa.Column("calculated_at", dt6, nullable=False, server_default=utc_now),
        sa.CheckConstraint("horizon_days >= 0", name="ck_es_results_horizon"),
        sa.CheckConstraint(
            "result_status IN ('COMPLETE', 'INCOMPLETE', 'DELISTED_PARTIAL', "
            "'SUSPENDED_PARTIAL', 'NO_BENCHMARK_DATA', 'LOOKAHEAD_REJECTED', 'INVALID_PRICE')",
            name="ck_es_results_status",
        ),
        sa.UniqueConstraint(
            "event_id",
            "horizon_days",
            "benchmark_id",
            "calculation_version",
            name="uq_es_results_idempotent",
        ),
        mysql_engine="InnoDB",
        mysql_charset="utf8mb4",
    )
    op.create_index("ix_es_results_entity_anchor", "event_study_results", ["entity_id", "event_anchor_utc"])
    op.create_index("ix_es_results_status_horizon", "event_study_results", ["result_status", "horizon_days"])


def downgrade() -> None:
    op.drop_table("event_study_results")
