"""align schema with pillar 1 entities, security_identifiers, corporate_actions, eod_prices, and filings specs

Revision ID: 0002_pillar1_spec_alignment
Revises: 0001_initial_pit_schema
Create Date: 2026-12-29 20:00:00+00:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import mysql

revision: str = "0002_pillar1_spec_alignment"
down_revision: str | Sequence[str] | None = "0001_initial_pit_schema"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_END_OF_TIME = "9999-12-31 23:59:59.999999"


def _create_sec_id_triggers() -> None:
    op.execute(f"""
    CREATE TRIGGER trg_sec_id_no_overlap_ins
    BEFORE INSERT ON security_identifiers
    FOR EACH ROW
    BEGIN
        IF EXISTS (
            SELECT 1 FROM security_identifiers
            WHERE identifier_id <> NEW.identifier_id
              AND (
                (entity_id = NEW.entity_id AND exchange = NEW.exchange)
                OR (NEW.ticker IS NOT NULL AND ticker = NEW.ticker AND exchange = NEW.exchange)
                OR (NEW.isin IS NOT NULL AND isin = NEW.isin AND exchange = NEW.exchange)
                OR (NEW.cik IS NOT NULL AND cik = NEW.cik AND entity_id <> NEW.entity_id)
              )
              AND valid_from < COALESCE(NEW.valid_to, '{_END_OF_TIME}')
              AND NEW.valid_from < COALESCE(valid_to, '{_END_OF_TIME}')
        ) THEN
            SIGNAL SQLSTATE '45000'
                SET MESSAGE_TEXT = 'Overlapping [valid_from, valid_to) assignment in security_identifiers';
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
            WHERE identifier_id <> NEW.identifier_id
              AND (
                (entity_id = NEW.entity_id AND exchange = NEW.exchange)
                OR (NEW.ticker IS NOT NULL AND ticker = NEW.ticker AND exchange = NEW.exchange)
                OR (NEW.isin IS NOT NULL AND isin = NEW.isin AND exchange = NEW.exchange)
                OR (NEW.cik IS NOT NULL AND cik = NEW.cik AND entity_id <> NEW.entity_id)
              )
              AND valid_from < COALESCE(NEW.valid_to, '{_END_OF_TIME}')
              AND NEW.valid_from < COALESCE(valid_to, '{_END_OF_TIME}')
        ) THEN
            SIGNAL SQLSTATE '45000'
                SET MESSAGE_TEXT = 'Overlapping [valid_from, valid_to) assignment in security_identifiers';
        END IF;
    END
    """)


def upgrade() -> None:
    dt6 = mysql.DATETIME(fsp=6)
    utc_now = sa.text("UTC_TIMESTAMP(6)")

    # A. Entities lifecycle fields & indexes
    op.add_column("entities", sa.Column("legal_name", sa.String(255), nullable=False, server_default=""))
    op.add_column("entities", sa.Column("country", sa.CHAR(2), nullable=False, server_default="US"))
    op.add_column("entities", sa.Column("sector", sa.String(128), nullable=True))
    op.add_column("entities", sa.Column("status", sa.String(32), nullable=False, server_default="ACTIVE"))
    op.add_column("entities", sa.Column("updated_at", dt6, nullable=False, server_default=utc_now))

    op.execute("""
    UPDATE entities e
    SET e.country = e.primary_country,
        e.updated_at = e.created_at_utc,
        e.legal_name = COALESCE(
            (SELECT m.legal_name FROM entity_metadata_history m
             WHERE m.entity_id = e.entity_id
             ORDER BY m.valid_from DESC LIMIT 1),
            e.source_record_id
        ),
        e.sector = (
            SELECT m.sector FROM entity_metadata_history m
            WHERE m.entity_id = e.entity_id
            ORDER BY m.valid_from DESC LIMIT 1
        ),
        e.status = COALESCE(
            (SELECT m.listing_status FROM entity_metadata_history m
             WHERE m.entity_id = e.entity_id
             ORDER BY m.valid_from DESC LIMIT 1),
            'ACTIVE'
        )
    """)

    op.create_check_constraint(
        "ck_entities_status",
        "entities",
        "status IN ('ACTIVE', 'DELISTED', 'MERGED', 'ACQUIRED', 'SUSPENDED', 'RECONSTRUCTED')",
    )
    op.create_index("ix_entities_country", "entities", ["country"])
    op.create_index("ix_entities_sector", "entities", ["sector"])
    op.create_index("ix_entities_status", "entities", ["status"])

    # B. Security identifiers alignment
    op.execute("DROP TRIGGER IF EXISTS trg_sec_id_no_overlap_upd")
    op.execute("DROP TRIGGER IF EXISTS trg_sec_id_no_overlap_ins")
    op.create_index(
        "ix_sec_id_entity_exch",
        "security_identifiers",
        ["entity_id", "exchange", "valid_from", "valid_to"],
    )
    op.drop_index("ix_sec_id_lookup", table_name="security_identifiers")
    op.drop_index("ix_sec_id_entity", table_name="security_identifiers")

    op.execute("ALTER TABLE security_identifiers CHANGE COLUMN id identifier_id CHAR(36) NOT NULL")
    op.execute(
        "ALTER TABLE security_identifiers CHANGE COLUMN retrieved_at_utc "
        "created_at DATETIME(6) NOT NULL DEFAULT UTC_TIMESTAMP(6)"
    )
    op.add_column("security_identifiers", sa.Column("isin", sa.String(32), nullable=True))
    op.add_column("security_identifiers", sa.Column("ticker", sa.String(64), nullable=True))
    op.add_column("security_identifiers", sa.Column("cik", sa.String(32), nullable=True))

    op.execute("""
    UPDATE security_identifiers s
    JOIN entities e ON e.entity_id = s.entity_id
    SET s.ticker = s.id_value,
        s.isin = e.isin,
        s.cik = e.cik
    """)

    op.execute("ALTER TABLE security_identifiers DROP CONSTRAINT ck_sec_id_type")
    op.drop_column("security_identifiers", "id_type")
    op.drop_column("security_identifiers", "id_value")

    op.create_index(
        "ix_sec_id_ticker_exch",
        "security_identifiers",
        ["ticker", "exchange", "valid_from", "valid_to"],
    )
    op.create_index(
        "ix_sec_id_isin_exch",
        "security_identifiers",
        ["isin", "exchange", "valid_from", "valid_to"],
    )
    op.create_index(
        "ix_sec_id_cik",
        "security_identifiers",
        ["cik", "valid_from", "valid_to"],
    )
    _create_sec_id_triggers()

    # C. Corporate actions alignment
    op.execute("ALTER TABLE corporate_actions CHANGE COLUMN announced_at_utc announced_at DATETIME(6) NULL")
    op.execute("ALTER TABLE corporate_actions CHANGE COLUMN effective_at_utc effective_at DATETIME(6) NOT NULL")
    op.add_column("corporate_actions", sa.Column("split_ratio", sa.Numeric(18, 8), nullable=True))
    op.add_column("corporate_actions", sa.Column("previous_entity_id", sa.CHAR(36), nullable=True))
    op.add_column("corporate_actions", sa.Column("successor_entity_id", sa.CHAR(36), nullable=True))
    op.add_column("corporate_actions", sa.Column("metadata", sa.JSON(), nullable=True))

    op.execute("""
    UPDATE corporate_actions
    SET split_ratio = CASE
        WHEN ratio_numerator IS NOT NULL AND ratio_denominator IS NOT NULL AND ratio_denominator <> 0
            THEN ratio_numerator / ratio_denominator
        ELSE NULL
    END,
    metadata = JSON_OBJECT()
    """)
    op.execute("ALTER TABLE corporate_actions MODIFY COLUMN metadata JSON NOT NULL")
    op.create_foreign_key(
        "fk_corp_prev_entity",
        "corporate_actions",
        "entities",
        ["previous_entity_id"],
        ["entity_id"],
        ondelete="RESTRICT",
    )
    op.create_foreign_key(
        "fk_corp_succ_entity",
        "corporate_actions",
        "entities",
        ["successor_entity_id"],
        ["entity_id"],
        ondelete="RESTRICT",
    )
    op.execute("ALTER TABLE corporate_actions DROP CONSTRAINT ck_corp_action_type")
    op.create_check_constraint(
        "ck_corp_action_type",
        "corporate_actions",
        "action_type IN ('SPLIT', 'REVERSE_SPLIT', 'MERGER', 'DEMERGER', 'ACQUISITION', "
        "'SPINOFF', 'FACE_VALUE_CHANGE', 'RECONSTRUCTION', 'RESTRUCTURING', 'CASH_DIVIDEND', "
        "'STOCK_DIVIDEND', 'BONUS', 'RIGHTS', 'DELISTING', 'SYMBOL_CHANGE')",
    )

    # D. Replace ohlcv_daily with range-partitioned eod_prices
    op.execute("""
    CREATE TABLE eod_prices (
        entity_id CHAR(36) NOT NULL,
        timestamp DATETIME(6) NOT NULL,
        exchange VARCHAR(16) NOT NULL,
        trade_date DATE NOT NULL,
        open DECIMAL(18, 6) NULL,
        high DECIMAL(18, 6) NULL,
        low DECIMAL(18, 6) NULL,
        close DECIMAL(18, 6) NULL,
        volume BIGINT NULL,
        adjusted_close DECIMAL(18, 6) NULL,
        split_factor DECIMAL(18, 8) NULL,
        face_value DECIMAL(18, 6) NULL,
        adjustment_method VARCHAR(64) NOT NULL,
        currency VARCHAR(8) NOT NULL,
        is_missing BOOLEAN NOT NULL DEFAULT 0,
        source_provider VARCHAR(64) NOT NULL,
        source_record_id VARCHAR(128) NOT NULL,
        retrieved_at DATETIME(6) NOT NULL DEFAULT UTC_TIMESTAMP(6),
        raw_payload_ref TEXT NOT NULL,
        processing_version VARCHAR(32) NOT NULL,
        data_quality_status VARCHAR(32) NOT NULL DEFAULT 'VERIFIED',
        PRIMARY KEY (entity_id, exchange, timestamp, adjustment_method),
        INDEX ix_eod_entity_ts (entity_id, timestamp),
        INDEX ix_eod_exchange_ts (exchange, timestamp),
        INDEX ix_eod_entity_date (entity_id, trade_date),
        CONSTRAINT ck_eod_adjustment_method CHECK (
            adjustment_method IN ('RAW_UNADJUSTED', 'SPLIT_ONLY', 'SPLIT_AND_DIVIDEND_TOTAL_RETURN')
        )
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
    PARTITION BY RANGE (YEAR(timestamp)) (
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

    op.execute("""
    INSERT INTO eod_prices (
        entity_id, timestamp, exchange, trade_date, open, high, low, close, volume,
        adjusted_close, split_factor, face_value, adjustment_method, currency, is_missing,
        source_provider, source_record_id, retrieved_at, raw_payload_ref, processing_version,
        data_quality_status
    )
    SELECT
        entity_id, trade_ts_utc, exchange, trade_date, open, high, low, close, volume,
        adj_close, NULL, NULL, adjustment_methodology, currency, is_missing,
        source_provider, source_record_id, retrieved_at_utc, raw_payload_ref, processing_version,
        data_quality_status
    FROM ohlcv_daily
    """)
    op.drop_table("ohlcv_daily")

    # E. Filings alignment
    op.add_column("filings", sa.Column("accession_number", sa.String(64), nullable=True))
    op.execute("ALTER TABLE filings CHANGE COLUMN period_end_date reporting_period_end DATE NULL")
    op.execute("ALTER TABLE filings CHANGE COLUMN raw_payload_ref raw_payload_reference TEXT NOT NULL")
    op.execute(
        "ALTER TABLE filings CHANGE COLUMN retrieved_at_utc retrieved_at DATETIME(6) NOT NULL DEFAULT UTC_TIMESTAMP(6)"
    )
    op.execute(
        "ALTER TABLE filings CHANGE COLUMN data_quality_status ingestion_status VARCHAR(32) NOT NULL DEFAULT 'VERIFIED'"
    )
    op.execute("""
    UPDATE filings
    SET accession_number = source_record_id
    WHERE source_provider = 'sec_edgar'
    """)
    op.create_unique_constraint("uq_filings_provider_accession", "filings", ["source_provider", "accession_number"])


def downgrade() -> None:
    op.drop_constraint("uq_filings_provider_accession", "filings", type_="unique")
    op.execute(
        "ALTER TABLE filings CHANGE COLUMN ingestion_status data_quality_status VARCHAR(32) NOT NULL DEFAULT 'VERIFIED'"
    )
    op.execute(
        "ALTER TABLE filings CHANGE COLUMN retrieved_at retrieved_at_utc DATETIME(6) NOT NULL DEFAULT UTC_TIMESTAMP(6)"
    )
    op.execute("ALTER TABLE filings CHANGE COLUMN raw_payload_reference raw_payload_ref TEXT NOT NULL")
    op.execute("ALTER TABLE filings CHANGE COLUMN reporting_period_end period_end_date DATE NULL")
    op.drop_column("filings", "accession_number")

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
    op.execute("""
    INSERT INTO ohlcv_daily (
        entity_id, exchange, trade_date, adjustment_methodology, trade_ts_utc,
        open, high, low, close, adj_close, volume, currency, is_missing,
        source_provider, source_record_id, retrieved_at_utc, raw_payload_ref,
        processing_version, data_quality_status
    )
    SELECT
        entity_id, exchange, trade_date, adjustment_method, timestamp,
        open, high, low, close, adjusted_close, volume, currency, is_missing,
        source_provider, source_record_id, retrieved_at, raw_payload_ref,
        processing_version, data_quality_status
    FROM eod_prices
    """)
    op.drop_table("eod_prices")

    op.execute("ALTER TABLE corporate_actions DROP CONSTRAINT ck_corp_action_type")
    op.drop_constraint("fk_corp_succ_entity", "corporate_actions", type_="foreignkey")
    op.drop_constraint("fk_corp_prev_entity", "corporate_actions", type_="foreignkey")
    op.drop_column("corporate_actions", "metadata")
    op.drop_column("corporate_actions", "successor_entity_id")
    op.drop_column("corporate_actions", "previous_entity_id")
    op.drop_column("corporate_actions", "split_ratio")
    op.execute("ALTER TABLE corporate_actions CHANGE COLUMN effective_at effective_at_utc DATETIME(6) NOT NULL")
    op.execute("ALTER TABLE corporate_actions CHANGE COLUMN announced_at announced_at_utc DATETIME(6) NULL")
    op.create_check_constraint(
        "ck_corp_action_type",
        "corporate_actions",
        "action_type IN ('SPLIT', 'REVERSE_SPLIT', 'CASH_DIVIDEND', 'STOCK_DIVIDEND', "
        "'BONUS', 'RIGHTS', 'MERGER', 'SPINOFF', 'DELISTING', 'SYMBOL_CHANGE')",
    )

    op.execute("DROP TRIGGER IF EXISTS trg_sec_id_no_overlap_upd")
    op.execute("DROP TRIGGER IF EXISTS trg_sec_id_no_overlap_ins")
    op.drop_index("ix_sec_id_cik", table_name="security_identifiers")
    op.drop_index("ix_sec_id_isin_exch", table_name="security_identifiers")
    op.drop_index("ix_sec_id_ticker_exch", table_name="security_identifiers")

    op.add_column("security_identifiers", sa.Column("id_type", sa.String(32), nullable=False, server_default="TICKER"))
    op.add_column("security_identifiers", sa.Column("id_value", sa.String(64), nullable=False, server_default=""))
    op.execute("""
    UPDATE security_identifiers
    SET id_type = CASE
            WHEN exchange = 'XNSE' THEN 'NSE_SYMBOL'
            WHEN exchange = 'XBOM' THEN 'BSE_SCRIP'
            ELSE 'TICKER'
        END,
        id_value = COALESCE(ticker, '')
    """)
    op.drop_column("security_identifiers", "cik")
    op.drop_column("security_identifiers", "ticker")
    op.drop_column("security_identifiers", "isin")
    op.execute(
        "ALTER TABLE security_identifiers CHANGE COLUMN created_at "
        "retrieved_at_utc DATETIME(6) NOT NULL DEFAULT UTC_TIMESTAMP(6)"
    )
    op.execute("ALTER TABLE security_identifiers CHANGE COLUMN identifier_id id CHAR(36) NOT NULL")
    op.create_check_constraint(
        "ck_sec_id_type",
        "security_identifiers",
        "id_type IN ('TICKER', 'CUSIP', 'ISIN', 'FIGI', 'NSE_SYMBOL', 'BSE_SCRIP', 'CIK')",
    )
    op.create_index(
        "ix_sec_id_lookup", "security_identifiers", ["exchange", "id_type", "id_value", "valid_from", "valid_to"]
    )
    op.create_index("ix_sec_id_entity", "security_identifiers", ["entity_id", "exchange", "id_type", "valid_from"])
    op.drop_index("ix_sec_id_entity_exch", table_name="security_identifiers")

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

    op.drop_index("ix_entities_status", table_name="entities")
    op.drop_index("ix_entities_sector", table_name="entities")
    op.drop_index("ix_entities_country", table_name="entities")
    op.execute("ALTER TABLE entities DROP CONSTRAINT ck_entities_status")
    op.drop_column("entities", "updated_at")
    op.drop_column("entities", "status")
    op.drop_column("entities", "sector")
    op.drop_column("entities", "country")
    op.drop_column("entities", "legal_name")
