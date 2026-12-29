"""initial point-in-time schema for mariadb with range partitioning and overlap triggers

Revision ID: 0001_initial_pit_schema
Revises:
Create Date: 2026-12-29 19:20:00+00:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import mysql

revision: str = "0001_initial_pit_schema"
down_revision: str | Sequence[str] | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_END_OF_TIME = "9999-12-31 23:59:59.999999"


def _utc_dt(nullable: bool = False, default_now: bool = False) -> sa.Column[sa.DateTime]:
    raise NotImplementedError


def upgrade() -> None:
    dt6 = mysql.DATETIME(fsp=6)
    utc_now = sa.text("UTC_TIMESTAMP(6)")

    op.create_table(
        "entities",
        sa.Column("entity_id", sa.CHAR(36), primary_key=True),
        sa.Column("entity_type", sa.String(32), nullable=False),
        sa.Column("primary_country", sa.String(8), nullable=False),
        sa.Column("cik", sa.String(32), nullable=True, unique=True),
        sa.Column("isin", sa.String(32), nullable=True),
        sa.Column("cin", sa.String(32), nullable=True),
        sa.Column("created_at_utc", dt6, nullable=False, server_default=utc_now),
        sa.Column("source_provider", sa.String(64), nullable=False),
        sa.Column("source_record_id", sa.String(128), nullable=False),
        sa.Column("retrieved_at_utc", dt6, nullable=False, server_default=utc_now),
        sa.Column("raw_payload_ref", sa.Text(), nullable=False),
        sa.Column("processing_version", sa.String(32), nullable=False),
        sa.CheckConstraint("entity_type IN ('EQUITY', 'ETF', 'INDEX')", name="ck_entities_type"),
        sa.CheckConstraint("primary_country IN ('US', 'IN')", name="ck_entities_country"),
        sa.UniqueConstraint("source_provider", "source_record_id", name="uq_entities_source"),
        mysql_engine="InnoDB",
        mysql_charset="utf8mb4",
    )

    op.create_table(
        "entity_metadata_history",
        sa.Column("id", sa.CHAR(36), primary_key=True),
        sa.Column(
            "entity_id",
            sa.CHAR(36),
            sa.ForeignKey("entities.entity_id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("legal_name", sa.String(255), nullable=False),
        sa.Column("sector", sa.String(128), nullable=True),
        sa.Column("industry", sa.String(128), nullable=True),
        sa.Column("listing_status", sa.String(32), nullable=False),
        sa.Column("delisted_reason", sa.String(255), nullable=True),
        sa.Column("primary_exchange", sa.String(16), nullable=False),
        sa.Column("currency", sa.String(8), nullable=False),
        sa.Column("valid_from", dt6, nullable=False),
        sa.Column("valid_to", dt6, nullable=True),
        sa.Column("source_provider", sa.String(64), nullable=False),
        sa.Column("source_record_id", sa.String(128), nullable=False),
        sa.Column("source_published_at", dt6, nullable=False),
        sa.Column("source_timezone", sa.String(64), nullable=False),
        sa.Column("retrieved_at_utc", dt6, nullable=False, server_default=utc_now),
        sa.Column("raw_payload_ref", sa.Text(), nullable=False),
        sa.Column("processing_version", sa.String(32), nullable=False),
        sa.Column("data_quality_status", sa.String(32), nullable=False, server_default="VERIFIED"),
        sa.CheckConstraint("valid_to IS NULL OR valid_to > valid_from", name="ck_entity_meta_interval"),
        sa.CheckConstraint(
            "listing_status IN ('ACTIVE', 'DELISTED', 'SUSPENDED', 'MERGED', 'ACQUIRED')",
            name="ck_entity_meta_status",
        ),
        sa.UniqueConstraint(
            "entity_id",
            "valid_from",
            "source_provider",
            "source_record_id",
            name="uq_entity_meta_src",
        ),
        mysql_engine="InnoDB",
        mysql_charset="utf8mb4",
    )
    op.create_index("ix_entity_meta_validity", "entity_metadata_history", ["entity_id", "valid_from", "valid_to"])

    op.execute(f"""
    CREATE TRIGGER trg_entity_meta_no_overlap_ins
    BEFORE INSERT ON entity_metadata_history
    FOR EACH ROW
    BEGIN
        IF EXISTS (
            SELECT 1 FROM entity_metadata_history
            WHERE entity_id = NEW.entity_id
              AND id <> NEW.id
              AND NOT (
                  valid_from = NEW.valid_from
                  AND source_provider = NEW.source_provider
                  AND source_record_id = NEW.source_record_id
              )
              AND valid_from < COALESCE(NEW.valid_to, '{_END_OF_TIME}')
              AND NEW.valid_from < COALESCE(valid_to, '{_END_OF_TIME}')
        ) THEN
            SIGNAL SQLSTATE '45000'
                SET MESSAGE_TEXT = 'Overlapping [valid_from, valid_to) interval in entity_metadata_history';
        END IF;
    END
    """)

    op.execute(f"""
    CREATE TRIGGER trg_entity_meta_no_overlap_upd
    BEFORE UPDATE ON entity_metadata_history
    FOR EACH ROW
    BEGIN
        IF EXISTS (
            SELECT 1 FROM entity_metadata_history
            WHERE entity_id = NEW.entity_id
              AND id <> NEW.id
              AND valid_from < COALESCE(NEW.valid_to, '{_END_OF_TIME}')
              AND NEW.valid_from < COALESCE(valid_to, '{_END_OF_TIME}')
        ) THEN
            SIGNAL SQLSTATE '45000'
                SET MESSAGE_TEXT = 'Overlapping [valid_from, valid_to) interval in entity_metadata_history';
        END IF;
    END
    """)

    op.create_table(
        "security_identifiers",
        sa.Column("id", sa.CHAR(36), primary_key=True),
        sa.Column(
            "entity_id",
            sa.CHAR(36),
            sa.ForeignKey("entities.entity_id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("exchange", sa.String(16), nullable=False),
        sa.Column("id_type", sa.String(32), nullable=False),
        sa.Column("id_value", sa.String(64), nullable=False),
        sa.Column("valid_from", dt6, nullable=False),
        sa.Column("valid_to", dt6, nullable=True),
        sa.Column("source_provider", sa.String(64), nullable=False),
        sa.Column("source_record_id", sa.String(128), nullable=False),
        sa.Column("retrieved_at_utc", dt6, nullable=False, server_default=utc_now),
        sa.Column("raw_payload_ref", sa.Text(), nullable=False),
        sa.Column("processing_version", sa.String(32), nullable=False),
        sa.Column("data_quality_status", sa.String(32), nullable=False, server_default="VERIFIED"),
        sa.CheckConstraint("valid_to IS NULL OR valid_to > valid_from", name="ck_sec_id_interval"),
        sa.CheckConstraint(
            "id_type IN ('TICKER', 'CUSIP', 'ISIN', 'FIGI', 'NSE_SYMBOL', 'BSE_SCRIP', 'CIK')",
            name="ck_sec_id_type",
        ),
        mysql_engine="InnoDB",
        mysql_charset="utf8mb4",
    )
    op.create_index(
        "ix_sec_id_lookup", "security_identifiers", ["exchange", "id_type", "id_value", "valid_from", "valid_to"]
    )
    op.create_index("ix_sec_id_entity", "security_identifiers", ["entity_id", "exchange", "id_type", "valid_from"])

    op.execute(f"""
    CREATE TRIGGER trg_sec_id_no_overlap_ins
    BEFORE INSERT ON security_identifiers
    FOR EACH ROW
    BEGIN
        IF EXISTS (
            SELECT 1 FROM security_identifiers
            WHERE id <> NEW.id
              AND (
                (entity_id = NEW.entity_id AND exchange = NEW.exchange AND id_type = NEW.id_type)
                OR (exchange = NEW.exchange AND id_type = NEW.id_type AND id_value = NEW.id_value)
            )
              AND valid_from < COALESCE(NEW.valid_to, '{_END_OF_TIME}')
              AND NEW.valid_from < COALESCE(valid_to, '{_END_OF_TIME}')
        ) THEN
            SIGNAL SQLSTATE '45000'
                SET MESSAGE_TEXT = 'Overlapping [valid_from, valid_to) interval in security_identifiers';
        END IF;
    END
    """)

    op.execute(f"""
    CREATE TRIGGER trg_sec_id_no_overlap_upd
    BEFORE UPDATE ON security_identifiers
    FOR EACH ROW
    BEGIN
        IF EXISTS (
            SELECT 1 FROM security_identifiers
            WHERE id <> NEW.id
              AND (
                (entity_id = NEW.entity_id AND exchange = NEW.exchange AND id_type = NEW.id_type)
                OR (exchange = NEW.exchange AND id_type = NEW.id_type AND id_value = NEW.id_value)
              )
              AND valid_from < COALESCE(NEW.valid_to, '{_END_OF_TIME}')
              AND NEW.valid_from < COALESCE(valid_to, '{_END_OF_TIME}')
        ) THEN
            SIGNAL SQLSTATE '45000'
                SET MESSAGE_TEXT = 'Overlapping [valid_from, valid_to) interval in security_identifiers';
        END IF;
    END
    """)

    op.create_table(
        "corporate_actions",
        sa.Column("action_id", sa.CHAR(36), primary_key=True),
        sa.Column(
            "entity_id",
            sa.CHAR(36),
            sa.ForeignKey("entities.entity_id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("action_type", sa.String(32), nullable=False),
        sa.Column("ex_date", sa.Date(), nullable=False),
        sa.Column("record_date", sa.Date(), nullable=True),
        sa.Column("pay_date", sa.Date(), nullable=True),
        sa.Column("effective_at_utc", dt6, nullable=False),
        sa.Column("announced_at_utc", dt6, nullable=True),
        sa.Column("ratio_numerator", sa.Numeric(18, 8), nullable=True),
        sa.Column("ratio_denominator", sa.Numeric(18, 8), nullable=True),
        sa.Column("cash_amount", sa.Numeric(18, 6), nullable=True),
        sa.Column("currency", sa.String(8), nullable=True),
        sa.Column("adjustment_methodology", sa.String(64), nullable=False),
        sa.Column("source_provider", sa.String(64), nullable=False),
        sa.Column("source_record_id", sa.String(128), nullable=False),
        sa.Column("source_published_at", dt6, nullable=False),
        sa.Column("source_timezone", sa.String(64), nullable=False),
        sa.Column("retrieved_at_utc", dt6, nullable=False, server_default=utc_now),
        sa.Column("raw_payload_ref", sa.Text(), nullable=False),
        sa.Column("processing_version", sa.String(32), nullable=False),
        sa.Column("data_quality_status", sa.String(32), nullable=False, server_default="VERIFIED"),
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
        mysql_engine="InnoDB",
        mysql_charset="utf8mb4",
    )
    op.create_index("ix_corp_actions_entity_exdate", "corporate_actions", ["entity_id", "ex_date"])

    op.create_table(
        "exchange_sessions",
        sa.Column("exchange", sa.String(16), primary_key=True),
        sa.Column("session_date", sa.Date(), primary_key=True),
        sa.Column("timezone", sa.String(64), nullable=False),
        sa.Column("pre_market_open_utc", dt6, nullable=True),
        sa.Column("session_open_utc", dt6, nullable=True),
        sa.Column("session_close_utc", dt6, nullable=True),
        sa.Column("post_market_close_utc", dt6, nullable=True),
        sa.Column("is_trading_day", sa.Boolean(), nullable=False),
        sa.Column("is_half_day", sa.Boolean(), nullable=False, server_default=sa.text("0")),
        sa.Column("session_type", sa.String(16), nullable=False),
        sa.Column("source_provider", sa.String(64), nullable=False),
        sa.Column("notes", sa.String(255), nullable=True),
        sa.CheckConstraint(
            "session_type IN ('REGULAR', 'HALF_DAY', 'SPECIAL', 'HOLIDAY')",
            name="ck_exchange_session_type",
        ),
        mysql_engine="InnoDB",
        mysql_charset="utf8mb4",
    )
    op.create_index("ix_exchange_sessions_open_utc", "exchange_sessions", ["exchange", "session_open_utc"])

    op.create_table(
        "calendar_overrides",
        sa.Column("override_id", sa.CHAR(36), primary_key=True),
        sa.Column("exchange", sa.String(16), nullable=False),
        sa.Column("session_date", sa.Date(), nullable=False),
        sa.Column("override_action", sa.String(32), nullable=False),
        sa.Column("session_open_utc", dt6, nullable=True),
        sa.Column("session_close_utc", dt6, nullable=True),
        sa.Column("reason", sa.String(255), nullable=False),
        sa.Column("created_at_utc", dt6, nullable=False, server_default=utc_now),
        sa.CheckConstraint(
            "override_action IN ('ADD_SPECIAL_SESSION', 'CLOSE_SESSION', 'MODIFY_HOURS')",
            name="ck_calendar_override_action",
        ),
        sa.UniqueConstraint("exchange", "session_date", name="uq_calendar_override_exch_date"),
        mysql_engine="InnoDB",
        mysql_charset="utf8mb4",
    )

    op.execute("""
    CREATE TABLE ohlcv_daily (
        entity_id CHAR(36) NOT NULL,
        exchange VARCHAR(16) NOT NULL,
        trade_date DATE NOT NULL,
        adjustment_methodology VARCHAR(64) NOT NULL,
        trade_ts_utc DATETIME(6) NOT NULL,
        open DECIMAL(18, 6) NULL,
        high DECIMAL(18, 6) NULL,
        low DECIMAL(18, 6) NULL,
        close DECIMAL(18, 6) NULL,
        adj_close DECIMAL(18, 6) NULL,
        volume BIGINT NULL,
        currency VARCHAR(8) NOT NULL,
        is_missing BOOLEAN NOT NULL DEFAULT 0,
        source_provider VARCHAR(64) NOT NULL,
        source_record_id VARCHAR(128) NOT NULL,
        retrieved_at_utc DATETIME(6) NOT NULL DEFAULT UTC_TIMESTAMP(6),
        raw_payload_ref TEXT NOT NULL,
        processing_version VARCHAR(32) NOT NULL,
        data_quality_status VARCHAR(32) NOT NULL DEFAULT 'VERIFIED',
        PRIMARY KEY (entity_id, exchange, trade_date, adjustment_methodology),
        INDEX ix_ohlcv_entity_date (entity_id, trade_date),
        CONSTRAINT ck_ohlcv_adjustment_method CHECK (
            adjustment_methodology IN ('RAW_UNADJUSTED', 'SPLIT_ONLY', 'SPLIT_AND_DIVIDEND_TOTAL_RETURN')
        )
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
    PARTITION BY RANGE (YEAR(trade_date)) (
        PARTITION p_pre2015 VALUES LESS THAN (2015),
        PARTITION p2015 VALUES LESS THAN (2016),
        PARTITION p2016 VALUES LESS THAN (2017),
        PARTITION p2017 VALUES LESS THAN (2018),
        PARTITION p2018 VALUES LESS THAN (2019),
        PARTITION p2019 VALUES LESS THAN (2020),
        PARTITION p2020 VALUES LESS THAN (2021),
        PARTITION p2021 VALUES LESS THAN (2022),
        PARTITION p2022 VALUES LESS THAN (2023),
        PARTITION p2023 VALUES LESS THAN (2024),
        PARTITION p2024 VALUES LESS THAN (2025),
        PARTITION p2025 VALUES LESS THAN (2026),
        PARTITION p2026 VALUES LESS THAN (2027),
        PARTITION p2027 VALUES LESS THAN (2028),
        PARTITION p_future VALUES LESS THAN MAXVALUE
    )
    """)

    op.create_table(
        "universe_membership",
        sa.Column("id", sa.CHAR(36), primary_key=True),
        sa.Column("universe_name", sa.String(64), nullable=False),
        sa.Column(
            "entity_id",
            sa.CHAR(36),
            sa.ForeignKey("entities.entity_id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("market", sa.String(8), nullable=False),
        sa.Column("membership_status", sa.String(32), nullable=False),
        sa.Column("reason", sa.String(255), nullable=False),
        sa.Column("valid_from", dt6, nullable=False),
        sa.Column("valid_to", dt6, nullable=True),
        sa.Column("source_provider", sa.String(64), nullable=False),
        sa.Column("source_record_id", sa.String(128), nullable=False),
        sa.Column("retrieved_at_utc", dt6, nullable=False, server_default=utc_now),
        sa.Column("raw_payload_ref", sa.Text(), nullable=False),
        sa.Column("processing_version", sa.String(32), nullable=False),
        sa.CheckConstraint("valid_to IS NULL OR valid_to > valid_from", name="ck_universe_interval"),
        sa.CheckConstraint("market IN ('US', 'IN')", name="ck_universe_market"),
        sa.CheckConstraint(
            "membership_status IN ('INCLUDED', 'DELISTED', 'EXCLUDED')",
            name="ck_universe_status",
        ),
        mysql_engine="InnoDB",
        mysql_charset="utf8mb4",
    )
    op.create_index("ix_universe_lookup", "universe_membership", ["universe_name", "market", "entity_id", "valid_from"])

    op.execute(f"""
    CREATE TRIGGER trg_universe_no_overlap_ins
    BEFORE INSERT ON universe_membership
    FOR EACH ROW
    BEGIN
        IF EXISTS (
            SELECT 1 FROM universe_membership
            WHERE universe_name = NEW.universe_name
              AND entity_id = NEW.entity_id
              AND id <> NEW.id
              AND valid_from < COALESCE(NEW.valid_to, '{_END_OF_TIME}')
              AND NEW.valid_from < COALESCE(valid_to, '{_END_OF_TIME}')
        ) THEN
            SIGNAL SQLSTATE '45000'
                SET MESSAGE_TEXT = 'Overlapping [valid_from, valid_to) interval in universe_membership';
        END IF;
    END
    """)

    op.execute(f"""
    CREATE TRIGGER trg_universe_no_overlap_upd
    BEFORE UPDATE ON universe_membership
    FOR EACH ROW
    BEGIN
        IF EXISTS (
            SELECT 1 FROM universe_membership
            WHERE universe_name = NEW.universe_name
              AND entity_id = NEW.entity_id
              AND id <> NEW.id
              AND valid_from < COALESCE(NEW.valid_to, '{_END_OF_TIME}')
              AND NEW.valid_from < COALESCE(valid_to, '{_END_OF_TIME}')
        ) THEN
            SIGNAL SQLSTATE '45000'
                SET MESSAGE_TEXT = 'Overlapping [valid_from, valid_to) interval in universe_membership';
        END IF;
    END
    """)

    op.create_table(
        "filings",
        sa.Column("filing_id", sa.CHAR(36), primary_key=True),
        sa.Column(
            "entity_id",
            sa.CHAR(36),
            sa.ForeignKey("entities.entity_id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("market", sa.String(8), nullable=False),
        sa.Column("exchange", sa.String(16), nullable=False),
        sa.Column("filing_type", sa.String(64), nullable=False),
        sa.Column("headline", sa.Text(), nullable=True),
        sa.Column("period_end_date", sa.Date(), nullable=True),
        sa.Column("source_published_at", dt6, nullable=False),
        sa.Column("source_timezone", sa.String(64), nullable=False),
        sa.Column("published_at_utc", dt6, nullable=False),
        sa.Column("next_exec_session_open_utc", dt6, nullable=False),
        sa.Column("next_exec_session_date", sa.Date(), nullable=False),
        sa.Column("source_provider", sa.String(64), nullable=False),
        sa.Column("source_record_id", sa.String(128), nullable=False),
        sa.Column("source_url", sa.Text(), nullable=True),
        sa.Column("retrieved_at_utc", dt6, nullable=False, server_default=utc_now),
        sa.Column("raw_payload_ref", sa.Text(), nullable=False),
        sa.Column("payload_sha256", sa.String(64), nullable=False),
        sa.Column("processing_version", sa.String(32), nullable=False),
        sa.Column("data_quality_status", sa.String(32), nullable=False, server_default="VERIFIED"),
        sa.CheckConstraint("market IN ('US', 'IN')", name="ck_filings_market"),
        sa.CheckConstraint("next_exec_session_open_utc >= published_at_utc", name="ck_filings_no_lookahead"),
        sa.UniqueConstraint("source_provider", "source_record_id", name="uq_filings_idempotent"),
        mysql_engine="InnoDB",
        mysql_charset="utf8mb4",
    )
    op.create_index("ix_filings_entity_exec", "filings", ["entity_id", "next_exec_session_open_utc"])
    op.create_index("ix_filings_type_pub", "filings", ["filing_type", "published_at_utc"])

    op.create_table(
        "data_quality_audit",
        sa.Column("audit_id", sa.CHAR(36), primary_key=True),
        sa.Column("run_id", sa.CHAR(36), nullable=False),
        sa.Column("checked_at_utc", dt6, nullable=False, server_default=utc_now),
        sa.Column(
            "entity_id",
            sa.CHAR(36),
            sa.ForeignKey("entities.entity_id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column("exchange", sa.String(16), nullable=True),
        sa.Column("domain", sa.String(32), nullable=False),
        sa.Column("check_name", sa.String(128), nullable=False),
        sa.Column("severity", sa.String(16), nullable=False),
        sa.Column("status", sa.String(16), nullable=False),
        sa.Column("details", sa.JSON(), nullable=False),
        sa.Column("source_provider", sa.String(64), nullable=True),
        sa.CheckConstraint(
            "domain IN ('PRICES', 'IDENTIFIERS', 'CORPORATE_ACTIONS', 'FILINGS', 'CALENDAR', 'UNIVERSE')",
            name="ck_dq_domain",
        ),
        sa.CheckConstraint("severity IN ('INFO', 'WARNING', 'ERROR', 'CRITICAL')", name="ck_dq_severity"),
        sa.CheckConstraint("status IN ('PASS', 'FAIL', 'BLOCKED', 'SKIPPED')", name="ck_dq_status"),
        mysql_engine="InnoDB",
        mysql_charset="utf8mb4",
    )
    op.create_index("ix_dq_run_status", "data_quality_audit", ["run_id", "status"])

    op.create_table(
        "event_study_runs",
        sa.Column("run_id", sa.CHAR(36), primary_key=True),
        sa.Column("name", sa.String(255), nullable=False),
        sa.Column("market", sa.String(8), nullable=False),
        sa.Column(
            "benchmark_entity_id",
            sa.CHAR(36),
            sa.ForeignKey("entities.entity_id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("model_type", sa.String(32), nullable=False),
        sa.Column("return_type", sa.String(16), nullable=False),
        sa.Column("estimation_start", sa.Integer(), nullable=False),
        sa.Column("estimation_end", sa.Integer(), nullable=False),
        sa.Column("event_start", sa.Integer(), nullable=False),
        sa.Column("event_end", sa.Integer(), nullable=False),
        sa.Column("created_at_utc", dt6, nullable=False, server_default=utc_now),
        sa.Column("parameters", sa.JSON(), nullable=False),
        sa.Column("summary_stats", sa.JSON(), nullable=False),
        sa.Column("status", sa.String(32), nullable=False, server_default="COMPLETED"),
        sa.CheckConstraint(
            "model_type IN ('MARKET_MODEL', 'MARKET_ADJUSTED', 'MEAN_ADJUSTED')", name="ck_es_model_type"
        ),
        sa.CheckConstraint("return_type IN ('SIMPLE', 'LOG')", name="ck_es_return_type"),
        sa.CheckConstraint("estimation_start < estimation_end", name="ck_es_est_window"),
        sa.CheckConstraint("event_start <= 0 AND event_end >= 0", name="ck_es_event_window"),
        mysql_engine="InnoDB",
        mysql_charset="utf8mb4",
    )

    op.create_table(
        "event_study_observations",
        sa.Column("obs_id", sa.CHAR(36), primary_key=True),
        sa.Column(
            "run_id",
            sa.CHAR(36),
            sa.ForeignKey("event_study_runs.run_id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "filing_id",
            sa.CHAR(36),
            sa.ForeignKey("filings.filing_id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column(
            "entity_id",
            sa.CHAR(36),
            sa.ForeignKey("entities.entity_id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("event_date", sa.Date(), nullable=False),
        sa.Column("next_exec_session_open_utc", dt6, nullable=False),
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
        sa.Column("data_quality_status", sa.String(32), nullable=False, server_default="VERIFIED"),
        sa.UniqueConstraint("run_id", "filing_id", "rel_day", name="uq_es_obs_run_filing_day"),
        mysql_engine="InnoDB",
        mysql_charset="utf8mb4",
    )
    op.create_index("ix_es_obs_run_day", "event_study_observations", ["run_id", "rel_day"])


def downgrade() -> None:
    op.execute("DROP TRIGGER IF EXISTS trg_universe_no_overlap_upd")
    op.execute("DROP TRIGGER IF EXISTS trg_universe_no_overlap_ins")
    op.execute("DROP TRIGGER IF EXISTS trg_sec_id_no_overlap_upd")
    op.execute("DROP TRIGGER IF EXISTS trg_sec_id_no_overlap_ins")
    op.execute("DROP TRIGGER IF EXISTS trg_entity_meta_no_overlap_upd")
    op.execute("DROP TRIGGER IF EXISTS trg_entity_meta_no_overlap_ins")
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
