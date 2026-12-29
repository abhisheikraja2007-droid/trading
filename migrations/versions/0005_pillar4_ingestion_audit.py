"""add ingestion_runs, ingestion_checkpoints, and filings.document_metadata for pillar 4

Revision ID: 0005_pillar4_ingestion_audit
Revises: 0004_universe_membership_basis
Create Date: 2026-12-30 02:10:00+00:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import mysql

revision: str = "0005_pillar4_ingestion_audit"
down_revision: str | Sequence[str] | None = "0004_universe_membership_basis"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    dt6 = mysql.DATETIME(fsp=6)
    utc_now = sa.text("UTC_TIMESTAMP(6)")

    op.add_column("filings", sa.Column("document_metadata", sa.JSON(), nullable=True))

    op.create_table(
        "ingestion_runs",
        sa.Column("run_id", sa.CHAR(36), primary_key=True),
        sa.Column("pipeline_name", sa.String(64), nullable=False),
        sa.Column("market", sa.String(16), nullable=False),
        sa.Column("universe_name", sa.String(64), nullable=True),
        sa.Column("status", sa.String(32), nullable=False, server_default="RUNNING"),
        sa.Column("started_at_utc", dt6, nullable=False, server_default=utc_now),
        sa.Column("finished_at_utc", dt6, nullable=True),
        sa.Column("lookback_days", sa.Integer(), nullable=False, server_default="730"),
        sa.Column("entities_total", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("entities_succeeded", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("entities_partial", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("entities_blocked", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("entities_failed", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("filings_ingested", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("ohlcv_bars_ingested", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("corporate_actions_ingested", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("missing_bars_flagged", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("metrics_json", sa.JSON(), nullable=False),
        sa.Column("error_summary", sa.Text(), nullable=True),
        sa.Column("processing_version", sa.String(32), nullable=False),
        sa.CheckConstraint("market IN ('US', 'IN', 'ALL')", name="ck_ing_runs_market"),
        sa.CheckConstraint(
            "status IN ('RUNNING', 'OK', 'PARTIAL', 'BLOCKED', 'FAILED')",
            name="ck_ing_runs_status",
        ),
        mysql_engine="InnoDB",
        mysql_charset="utf8mb4",
    )
    op.create_index("ix_ing_runs_market_started", "ingestion_runs", ["market", "started_at_utc"])
    op.create_index("ix_ing_runs_status", "ingestion_runs", ["status"])

    op.create_table(
        "ingestion_checkpoints",
        sa.Column("checkpoint_id", sa.CHAR(36), primary_key=True),
        sa.Column(
            "run_id",
            sa.CHAR(36),
            sa.ForeignKey("ingestion_runs.run_id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column(
            "entity_id",
            sa.CHAR(36),
            sa.ForeignKey("entities.entity_id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("market", sa.String(8), nullable=False),
        sa.Column("exchange", sa.String(16), nullable=False),
        sa.Column("source_provider", sa.String(64), nullable=False),
        sa.Column("data_domain", sa.String(32), nullable=False),
        sa.Column("status", sa.String(32), nullable=False),
        sa.Column("failure_reason", sa.String(64), nullable=True),
        sa.Column("last_cursor", sa.String(255), nullable=True),
        sa.Column("last_source_date", sa.Date(), nullable=True),
        sa.Column("records_ingested", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("records_rejected", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("last_attempt_utc", dt6, nullable=False, server_default=utc_now),
        sa.Column("last_success_utc", dt6, nullable=True),
        sa.Column("details_json", sa.JSON(), nullable=False),
        sa.CheckConstraint("market IN ('US', 'IN')", name="ck_ing_ckpt_market"),
        sa.CheckConstraint(
            "data_domain IN ('FILINGS', 'PRICES', 'CORPORATE_ACTIONS')",
            name="ck_ing_ckpt_domain",
        ),
        sa.CheckConstraint(
            "status IN ('OK', 'PARTIAL', 'BLOCKED', 'FAILED')",
            name="ck_ing_ckpt_status",
        ),
        sa.CheckConstraint(
            "failure_reason IS NULL OR failure_reason IN "
            "('NO_SOURCE_RECORD', 'SOURCE_INACCESSIBLE', 'UNSUPPORTED_IDENTIFIER', "
            "'HISTORICAL_COVERAGE_UNAVAILABLE', 'PARSING_FAILURE')",
            name="ck_ing_ckpt_failure_reason",
        ),
        sa.UniqueConstraint(
            "entity_id",
            "exchange",
            "source_provider",
            "data_domain",
            name="uq_ing_ckpt_entity_provider_domain",
        ),
        mysql_engine="InnoDB",
        mysql_charset="utf8mb4",
    )
    op.create_index("ix_ing_ckpt_status_domain", "ingestion_checkpoints", ["status", "data_domain"])
    op.create_index("ix_ing_ckpt_run", "ingestion_checkpoints", ["run_id"])


def downgrade() -> None:
    op.drop_table("ingestion_checkpoints")
    op.drop_table("ingestion_runs")
    op.drop_column("filings", "document_metadata")
