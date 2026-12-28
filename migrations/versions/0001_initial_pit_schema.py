"""initial point-in-time schema and timescaledb hypertable

Revision ID: 0001_initial_pit_schema
Revises:
Create Date: 2026-12-28 18:00:00+00:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0001_initial_pit_schema"
down_revision: str | Sequence[str] | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute("CREATE EXTENSION IF NOT EXISTS timescaledb;")
    op.execute("CREATE EXTENSION IF NOT EXISTS btree_gist;")

    op.create_table(
        "entities",
        sa.Column("entity_id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("entity_type", sa.Text(), nullable=False),
        sa.Column("primary_country", sa.Text(), nullable=False),
        sa.Column("cik", sa.Text(), nullable=True, unique=True),
        sa.Column("isin", sa.Text(), nullable=True),
        sa.Column("cin", sa.Text(), nullable=True),
        sa.Column(
            "created_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column("source_provider", sa.Text(), nullable=False),
        sa.Column("source_record_id", sa.Text(), nullable=False),
        sa.Column(
            "retrieved_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column("raw_payload_ref", sa.Text(), nullable=False),
        sa.Column("processing_version", sa.Text(), nullable=False),
        sa.CheckConstraint("entity_type IN ('EQUITY', 'ETF', 'INDEX')", name="ck_entities_type"),
        sa.CheckConstraint("primary_country IN ('US', 'IN')", name="ck_entities_country"),
        sa.UniqueConstraint("source_provider", "source_record_id", name="uq_entities_source"),
    )

    op.create_table(
        "entity_metadata_history",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column(
            "entity_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("entities.entity_id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("legal_name", sa.Text(), nullable=False),
        sa.Column("sector", sa.Text(), nullable=True),
        sa.Column("industry", sa.Text(), nullable=True),
        sa.Column("listing_status", sa.Text(), nullable=False),
        sa.Column("delisted_reason", sa.Text(), nullable=True),
        sa.Column("primary_exchange", sa.Text(), nullable=False),
        sa.Column("currency", sa.Text(), nullable=False),
        sa.Column("valid_from", sa.DateTime(timezone=True), nullable=False),
        sa.Column("valid_to", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "validity_range",
            postgresql.TSTZRANGE(),
            sa.Computed("tstzrange(valid_from, valid_to, '[)')", persisted=True),
            nullable=False,
        ),
        sa.Column("source_provider", sa.Text(), nullable=False),
        sa.Column("source_record_id", sa.Text(), nullable=False),
        sa.Column("source_published_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("source_timezone", sa.Text(), nullable=False),
        sa.Column(
            "retrieved_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column("raw_payload_ref", sa.Text(), nullable=False),
        sa.Column("processing_version", sa.Text(), nullable=False),
        sa.Column("data_quality_status", sa.Text(), nullable=False, server_default="VERIFIED"),
        sa.CheckConstraint("valid_to IS NULL OR valid_to > valid_from", name="ck_entity_meta_interval"),
        sa.CheckConstraint(
            "listing_status IN ('ACTIVE', 'DELISTED', 'SUSPENDED', 'MERGED', 'ACQUIRED')",
            name="ck_entity_meta_status",
        ),
        postgresql.ExcludeConstraint(
            ("entity_id", "="),
            ("validity_range", "&&"),
            name="excl_entity_meta_no_overlap",
            using="gist",
        ),
        sa.UniqueConstraint(
            "entity_id",
            "valid_from",
            "source_provider",
            "source_record_id",
            name="uq_entity_meta_src",
        ),
    )
    op.create_index(
        "ix_entity_meta_validity_gist",
        "entity_metadata_history",
        ["validity_range"],
        postgresql_using="gist",
    )

    op.create_table(
        "security_identifiers",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column(
            "entity_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("entities.entity_id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("exchange", sa.Text(), nullable=False),
        sa.Column("id_type", sa.Text(), nullable=False),
        sa.Column("id_value", sa.Text(), nullable=False),
        sa.Column("valid_from", sa.DateTime(timezone=True), nullable=False),
        sa.Column("valid_to", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "validity_range",
            postgresql.TSTZRANGE(),
            sa.Computed("tstzrange(valid_from, valid_to, '[)')", persisted=True),
            nullable=False,
        ),
        sa.Column("source_provider", sa.Text(), nullable=False),
        sa.Column("source_record_id", sa.Text(), nullable=False),
        sa.Column(
            "retrieved_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column("raw_payload_ref", sa.Text(), nullable=False),
        sa.Column("processing_version", sa.Text(), nullable=False),
        sa.Column("data_quality_status", sa.Text(), nullable=False, server_default="VERIFIED"),
        sa.CheckConstraint("valid_to IS NULL OR valid_to > valid_from", name="ck_sec_id_interval"),
        sa.CheckConstraint(
            "id_type IN ('TICKER', 'CUSIP', 'ISIN', 'FIGI', 'NSE_SYMBOL', 'BSE_SCRIP', 'CIK')",
            name="ck_sec_id_type",
        ),
        postgresql.ExcludeConstraint(
            ("entity_id", "="),
            ("exchange", "="),
            ("id_type", "="),
            ("validity_range", "&&"),
            name="excl_sec_id_entity_no_overlap",
            using="gist",
        ),
        postgresql.ExcludeConstraint(
            ("exchange", "="),
            ("id_type", "="),
            ("id_value", "="),
            ("validity_range", "&&"),
            name="excl_sec_id_symbol_no_overlap",
            using="gist",
        ),
    )
    op.create_index("ix_sec_id_lookup", "security_identifiers", ["exchange", "id_type", "id_value"])

    op.create_table(
        "corporate_actions",
        sa.Column("action_id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column(
            "entity_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("entities.entity_id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("action_type", sa.Text(), nullable=False),
        sa.Column("ex_date", sa.Date(), nullable=False),
        sa.Column("record_date", sa.Date(), nullable=True),
        sa.Column("pay_date", sa.Date(), nullable=True),
        sa.Column("effective_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("announced_at_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column("ratio_numerator", sa.Numeric(18, 8), nullable=True),
        sa.Column("ratio_denominator", sa.Numeric(18, 8), nullable=True),
        sa.Column("cash_amount", sa.Numeric(18, 6), nullable=True),
        sa.Column("currency", sa.Text(), nullable=True),
        sa.Column("adjustment_methodology", sa.Text(), nullable=False),
        sa.Column("source_provider", sa.Text(), nullable=False),
        sa.Column("source_record_id", sa.Text(), nullable=False),
        sa.Column("source_published_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("source_timezone", sa.Text(), nullable=False),
        sa.Column(
            "retrieved_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column("raw_payload_ref", sa.Text(), nullable=False),
        sa.Column("processing_version", sa.Text(), nullable=False),
        sa.Column("data_quality_status", sa.Text(), nullable=False, server_default="VERIFIED"),
        sa.CheckConstraint(
            "action_type IN ('SPLIT', 'REVERSE_SPLIT', 'CASH_DIVIDEND', 'STOCK_DIVIDEND', "
            "'BONUS', 'RIGHTS', 'MERGER', 'SPINOFF', 'DELISTING', 'SYMBOL_CHANGE')",
            name="ck_corp_action_type",
        ),
        sa.UniqueConstraint(
            "entity_id",
            "action_type",
            "ex_date",
            "source_provider",
            "source_record_id",
            name="uq_corp_actions_idempotent",
        ),
    )
    op.create_index("ix_corp_actions_entity_exdate", "corporate_actions", ["entity_id", "ex_date"])

    op.create_table(
        "exchange_sessions",
        sa.Column("exchange", sa.Text(), primary_key=True),
        sa.Column("session_date", sa.Date(), primary_key=True),
        sa.Column("timezone", sa.Text(), nullable=False),
        sa.Column("pre_market_open_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column("session_open_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column("session_close_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column("post_market_close_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column("is_trading_day", sa.Boolean(), nullable=False),
        sa.Column("is_half_day", sa.Boolean(), nullable=False, server_default=sa.text("false")),
        sa.Column("session_type", sa.Text(), nullable=False),
        sa.Column("source_provider", sa.Text(), nullable=False),
        sa.Column("notes", sa.Text(), nullable=True),
        sa.CheckConstraint(
            "session_type IN ('REGULAR', 'HALF_DAY', 'SPECIAL', 'HOLIDAY')",
            name="ck_exchange_session_type",
        ),
    )
    op.create_index("ix_exchange_sessions_open_utc", "exchange_sessions", ["exchange", "session_open_utc"])

    op.create_table(
        "calendar_overrides",
        sa.Column("override_id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("exchange", sa.Text(), nullable=False),
        sa.Column("session_date", sa.Date(), nullable=False),
        sa.Column("override_action", sa.Text(), nullable=False),
        sa.Column("session_open_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column("session_close_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column("reason", sa.Text(), nullable=False),
        sa.Column(
            "created_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.CheckConstraint(
            "override_action IN ('ADD_SPECIAL_SESSION', 'CLOSE_SESSION', 'MODIFY_HOURS')",
            name="ck_calendar_override_action",
        ),
        sa.UniqueConstraint("exchange", "session_date", name="uq_calendar_override_exch_date"),
    )

    op.create_table(
        "ohlcv_daily",
        sa.Column(
            "entity_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("entities.entity_id", ondelete="RESTRICT"),
            primary_key=True,
        ),
        sa.Column("exchange", sa.Text(), primary_key=True),
        sa.Column("trade_ts_utc", sa.DateTime(timezone=True), primary_key=True),
        sa.Column("adjustment_methodology", sa.Text(), primary_key=True),
        sa.Column("trade_date", sa.Date(), nullable=False),
        sa.Column("open", sa.Numeric(18, 6), nullable=True),
        sa.Column("high", sa.Numeric(18, 6), nullable=True),
        sa.Column("low", sa.Numeric(18, 6), nullable=True),
        sa.Column("close", sa.Numeric(18, 6), nullable=True),
        sa.Column("adj_close", sa.Numeric(18, 6), nullable=True),
        sa.Column("volume", sa.BigInteger(), nullable=True),
        sa.Column("currency", sa.Text(), nullable=False),
        sa.Column("is_missing", sa.Boolean(), nullable=False, server_default=sa.text("false")),
        sa.Column("source_provider", sa.Text(), nullable=False),
        sa.Column("source_record_id", sa.Text(), nullable=False),
        sa.Column(
            "retrieved_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column("raw_payload_ref", sa.Text(), nullable=False),
        sa.Column("processing_version", sa.Text(), nullable=False),
        sa.Column("data_quality_status", sa.Text(), nullable=False, server_default="VERIFIED"),
        sa.CheckConstraint(
            "adjustment_methodology IN ('RAW_UNADJUSTED', 'SPLIT_ONLY', 'SPLIT_AND_DIVIDEND_TOTAL_RETURN')",
            name="ck_ohlcv_adjustment_method",
        ),
    )
    op.create_index("ix_ohlcv_entity_date", "ohlcv_daily", ["entity_id", "trade_date"])
    op.execute(
        "SELECT create_hypertable('ohlcv_daily', 'trade_ts_utc', "
        "chunk_time_interval => INTERVAL '1 year', if_not_exists => TRUE);"
    )

    op.create_table(
        "universe_membership",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("universe_name", sa.Text(), nullable=False),
        sa.Column(
            "entity_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("entities.entity_id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("market", sa.Text(), nullable=False),
        sa.Column("membership_status", sa.Text(), nullable=False),
        sa.Column("reason", sa.Text(), nullable=False),
        sa.Column("valid_from", sa.DateTime(timezone=True), nullable=False),
        sa.Column("valid_to", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "validity_range",
            postgresql.TSTZRANGE(),
            sa.Computed("tstzrange(valid_from, valid_to, '[)')", persisted=True),
            nullable=False,
        ),
        sa.Column("source_provider", sa.Text(), nullable=False),
        sa.Column("source_record_id", sa.Text(), nullable=False),
        sa.Column(
            "retrieved_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column("raw_payload_ref", sa.Text(), nullable=False),
        sa.Column("processing_version", sa.Text(), nullable=False),
        sa.CheckConstraint("valid_to IS NULL OR valid_to > valid_from", name="ck_universe_interval"),
        sa.CheckConstraint("market IN ('US', 'IN')", name="ck_universe_market"),
        sa.CheckConstraint(
            "membership_status IN ('INCLUDED', 'DELISTED', 'EXCLUDED')",
            name="ck_universe_status",
        ),
        postgresql.ExcludeConstraint(
            ("universe_name", "="),
            ("entity_id", "="),
            ("validity_range", "&&"),
            name="excl_universe_no_overlap",
            using="gist",
        ),
    )
    op.create_index("ix_universe_lookup", "universe_membership", ["universe_name", "market"])

    op.create_table(
        "filings",
        sa.Column("filing_id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column(
            "entity_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("entities.entity_id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("market", sa.Text(), nullable=False),
        sa.Column("exchange", sa.Text(), nullable=False),
        sa.Column("filing_type", sa.Text(), nullable=False),
        sa.Column("headline", sa.Text(), nullable=True),
        sa.Column("period_end_date", sa.Date(), nullable=True),
        sa.Column("source_published_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("source_timezone", sa.Text(), nullable=False),
        sa.Column("published_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("next_exec_session_open_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("next_exec_session_date", sa.Date(), nullable=False),
        sa.Column("source_provider", sa.Text(), nullable=False),
        sa.Column("source_record_id", sa.Text(), nullable=False),
        sa.Column("source_url", sa.Text(), nullable=True),
        sa.Column(
            "retrieved_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column("raw_payload_ref", sa.Text(), nullable=False),
        sa.Column("payload_sha256", sa.Text(), nullable=False),
        sa.Column("processing_version", sa.Text(), nullable=False),
        sa.Column("data_quality_status", sa.Text(), nullable=False, server_default="VERIFIED"),
        sa.CheckConstraint("market IN ('US', 'IN')", name="ck_filings_market"),
        sa.CheckConstraint("next_exec_session_open_utc >= published_at_utc", name="ck_filings_no_lookahead"),
        sa.UniqueConstraint("source_provider", "source_record_id", name="uq_filings_idempotent"),
    )
    op.create_index("ix_filings_entity_exec", "filings", ["entity_id", "next_exec_session_open_utc"])
    op.create_index("ix_filings_type_pub", "filings", ["filing_type", "published_at_utc"])

    op.create_table(
        "data_quality_audit",
        sa.Column("audit_id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("run_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column(
            "checked_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column(
            "entity_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("entities.entity_id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column("exchange", sa.Text(), nullable=True),
        sa.Column("domain", sa.Text(), nullable=False),
        sa.Column("check_name", sa.Text(), nullable=False),
        sa.Column("severity", sa.Text(), nullable=False),
        sa.Column("status", sa.Text(), nullable=False),
        sa.Column(
            "details", postgresql.JSONB(astext_type=sa.Text()), nullable=False, server_default=sa.text("'{}'::jsonb")
        ),
        sa.Column("source_provider", sa.Text(), nullable=True),
        sa.CheckConstraint(
            "domain IN ('PRICES', 'IDENTIFIERS', 'CORPORATE_ACTIONS', 'FILINGS', 'CALENDAR', 'UNIVERSE')",
            name="ck_dq_domain",
        ),
        sa.CheckConstraint("severity IN ('INFO', 'WARNING', 'ERROR', 'CRITICAL')", name="ck_dq_severity"),
        sa.CheckConstraint("status IN ('PASS', 'FAIL', 'BLOCKED', 'SKIPPED')", name="ck_dq_status"),
    )
    op.create_index("ix_dq_run_status", "data_quality_audit", ["run_id", "status"])

    op.create_table(
        "event_study_runs",
        sa.Column("run_id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("market", sa.Text(), nullable=False),
        sa.Column(
            "benchmark_entity_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("entities.entity_id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("model_type", sa.Text(), nullable=False),
        sa.Column("return_type", sa.Text(), nullable=False),
        sa.Column("estimation_start", sa.Integer(), nullable=False),
        sa.Column("estimation_end", sa.Integer(), nullable=False),
        sa.Column("event_start", sa.Integer(), nullable=False),
        sa.Column("event_end", sa.Integer(), nullable=False),
        sa.Column(
            "created_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column(
            "parameters", postgresql.JSONB(astext_type=sa.Text()), nullable=False, server_default=sa.text("'{}'::jsonb")
        ),
        sa.Column(
            "summary_stats",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
        sa.Column("status", sa.Text(), nullable=False, server_default="COMPLETED"),
        sa.CheckConstraint(
            "model_type IN ('MARKET_MODEL', 'MARKET_ADJUSTED', 'MEAN_ADJUSTED')", name="ck_es_model_type"
        ),
        sa.CheckConstraint("return_type IN ('SIMPLE', 'LOG')", name="ck_es_return_type"),
        sa.CheckConstraint("estimation_start < estimation_end", name="ck_es_est_window"),
        sa.CheckConstraint("event_start <= 0 AND event_end >= 0", name="ck_es_event_window"),
    )

    op.create_table(
        "event_study_observations",
        sa.Column("obs_id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column(
            "run_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("event_study_runs.run_id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "filing_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("filings.filing_id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column(
            "entity_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("entities.entity_id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("event_date", sa.Date(), nullable=False),
        sa.Column("next_exec_session_open_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("rel_day", sa.Integer(), nullable=False),
        sa.Column("trade_date", sa.Date(), nullable=False),
        sa.Column("stock_return", sa.Double(), nullable=False),
        sa.Column("benchmark_return", sa.Double(), nullable=False),
        sa.Column("expected_return", sa.Double(), nullable=False),
        sa.Column("abnormal_return", sa.Double(), nullable=False),
        sa.Column("cumulative_abnormal_return", sa.Double(), nullable=False),
        sa.Column("buy_and_hold_abnormal_return", sa.Double(), nullable=False),
        sa.Column("alpha", sa.Double(), nullable=True),
        sa.Column("beta", sa.Double(), nullable=True),
        sa.Column("estimation_obs_count", sa.Integer(), nullable=False),
        sa.Column("data_quality_status", sa.Text(), nullable=False, server_default="VERIFIED"),
        sa.UniqueConstraint("run_id", "filing_id", "rel_day", name="uq_es_obs_run_filing_day"),
    )
    op.create_index("ix_es_obs_run_day", "event_study_observations", ["run_id", "rel_day"])


def downgrade() -> None:
    op.drop_table("event_study_observations")
    op.drop_table("event_study_runs")
    op.drop_table("data_quality_audit")
    op.drop_table("filings")
    op.drop_table("universe_membership")
    op.drop_table("ohlcv_daily")
    op.drop_table("calendar_overrides")
    op.drop_table("exchange_sessions")
    op.drop_table("corporate_actions")
    op.drop_table("security_identifiers")
    op.drop_table("entity_metadata_history")
    op.drop_table("entities")
