"""pillar 2 exchange_calendar schema and filing calendar version auditability

Revision ID: 0003_pillar2_exchange_calendar
Revises: 0002_pillar1_spec_alignment
Create Date: 2026-12-29 20:15:00+00:00
"""

from collections.abc import Sequence
from importlib.metadata import version

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import mysql

revision: str = "0003_pillar2_exchange_calendar"
down_revision: str | Sequence[str] | None = "0002_pillar1_spec_alignment"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    dt6 = mysql.DATETIME(fsp=6)
    utc_now = sa.text("UTC_TIMESTAMP(6)")
    try:
        xcal_ver = f"exchange_calendars=={version('exchange-calendars')}"
    except Exception:
        xcal_ver = "exchange_calendars==unknown"

    op.create_table(
        "exchange_calendar",
        sa.Column("session_id", sa.CHAR(36), primary_key=True),
        sa.Column("exchange", sa.String(16), nullable=False),
        sa.Column("session_date", sa.Date(), nullable=False),
        sa.Column("timezone", sa.String(64), nullable=False),
        sa.Column("session_type", sa.String(32), nullable=False),
        sa.Column("market_open_local", dt6, nullable=True),
        sa.Column("market_close_local", dt6, nullable=True),
        sa.Column("pre_market_open_utc", dt6, nullable=True),
        sa.Column("session_open_utc", dt6, nullable=False),
        sa.Column("session_close_utc", dt6, nullable=False),
        sa.Column("post_market_close_utc", dt6, nullable=True),
        sa.Column("is_trading_day", sa.Boolean(), nullable=False),
        sa.Column("is_half_day", sa.Boolean(), nullable=False, server_default=sa.text("0")),
        sa.Column("calendar_source", sa.String(64), nullable=False),
        sa.Column("calendar_version", sa.String(64), nullable=False),
        sa.Column("last_verified_at", dt6, nullable=False, server_default=utc_now),
        sa.Column("notes", sa.String(255), nullable=True),
        sa.CheckConstraint(
            "session_type IN ('REGULAR', 'HALF_DAY', 'SPECIAL', 'HOLIDAY')",
            name="ck_exch_cal_session_type",
        ),
        sa.CheckConstraint(
            "is_trading_day = 0 OR session_close_utc > session_open_utc",
            name="ck_exch_cal_open_before_close",
        ),
        sa.UniqueConstraint("exchange", "session_date", "session_type", name="uq_exch_cal_exch_date_type"),
        mysql_engine="InnoDB",
        mysql_charset="utf8mb4",
    )
    op.create_index("ix_exch_cal_open_utc", "exchange_calendar", ["exchange", "is_trading_day", "session_open_utc"])
    op.create_index("ix_exch_cal_date", "exchange_calendar", ["exchange", "session_date"])

    op.execute(f"""
    INSERT INTO exchange_calendar (
        session_id, exchange, session_date, timezone, session_type,
        market_open_local, market_close_local, pre_market_open_utc,
        session_open_utc, session_close_utc, post_market_close_utc,
        is_trading_day, is_half_day, calendar_source, calendar_version,
        last_verified_at, notes
    )
    SELECT
        UUID(),
        exchange,
        session_date,
        timezone,
        session_type,
        CASE
            WHEN is_trading_day = 1 AND session_open_utc IS NOT NULL
                THEN CONVERT_TZ(session_open_utc, '+00:00', timezone)
            ELSE NULL
        END,
        CASE
            WHEN is_trading_day = 1 AND session_close_utc IS NOT NULL
                THEN CONVERT_TZ(session_close_utc, '+00:00', timezone)
            ELSE NULL
        END,
        pre_market_open_utc,
        COALESCE(session_open_utc, CAST(session_date AS DATETIME(6))),
        COALESCE(session_close_utc, CAST(session_date AS DATETIME(6))),
        post_market_close_utc,
        is_trading_day,
        is_half_day,
        source_provider,
        '{xcal_ver}',
        UTC_TIMESTAMP(6),
        notes
    FROM exchange_sessions
    """)
    op.drop_table("exchange_sessions")

    op.add_column("filings", sa.Column("calendar_version", sa.String(64), nullable=True))
    op.add_column("filings", sa.Column("calendar_session_id", sa.CHAR(36), nullable=True))
    op.execute(f"UPDATE filings SET calendar_version = '{xcal_ver}' WHERE calendar_version IS NULL")

    op.create_table(
        "execution_mapping_audit",
        sa.Column("mapping_id", sa.CHAR(36), primary_key=True),
        sa.Column(
            "filing_id",
            sa.CHAR(36),
            sa.ForeignKey("filings.filing_id", ondelete="CASCADE"),
            nullable=True,
        ),
        sa.Column("exchange", sa.String(16), nullable=False),
        sa.Column("published_at_utc", dt6, nullable=False),
        sa.Column("next_exec_session_open_utc", dt6, nullable=False),
        sa.Column("next_exec_session_date", sa.Date(), nullable=False),
        sa.Column("calendar_session_id", sa.CHAR(36), nullable=True),
        sa.Column("calendar_source", sa.String(64), nullable=False),
        sa.Column("calendar_version", sa.String(64), nullable=False),
        sa.Column("mapped_at_utc", dt6, nullable=False, server_default=utc_now),
        sa.CheckConstraint(
            "next_exec_session_open_utc >= published_at_utc",
            name="ck_exec_map_no_lookahead",
        ),
        mysql_engine="InnoDB",
        mysql_charset="utf8mb4",
    )
    op.create_index("ix_exec_map_filing", "execution_mapping_audit", ["filing_id", "mapped_at_utc"])


def downgrade() -> None:
    op.drop_table("execution_mapping_audit")
    op.drop_column("filings", "calendar_session_id")
    op.drop_column("filings", "calendar_version")

    dt6 = mysql.DATETIME(fsp=6)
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
    op.execute("""
    INSERT INTO exchange_sessions (
        exchange, session_date, timezone, pre_market_open_utc,
        session_open_utc, session_close_utc, post_market_close_utc,
        is_trading_day, is_half_day, session_type, source_provider, notes
    )
    SELECT
        exchange, session_date, timezone, pre_market_open_utc,
        CASE WHEN is_trading_day = 1 THEN session_open_utc ELSE NULL END,
        CASE WHEN is_trading_day = 1 THEN session_close_utc ELSE NULL END,
        post_market_close_utc, is_trading_day, is_half_day, session_type,
        calendar_source, notes
    FROM exchange_calendar
    """)
    op.drop_index("ix_exch_cal_date", table_name="exchange_calendar")
    op.drop_index("ix_exch_cal_open_utc", table_name="exchange_calendar")
    op.drop_table("exchange_calendar")
