"""create phase 2 step 2 macro factors, vintage observations, and exposure hypotheses

Revision ID: 0009_step2_macro
Revises: 0008_step1_forensics
Create Date: 2026-12-30 17:45:00+00:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import mysql

revision: str = "0009_step2_macro"
down_revision: str | Sequence[str] | None = "0008_step1_forensics"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    dt6 = mysql.DATETIME(fsp=6)
    utc_now = sa.text("UTC_TIMESTAMP(6)")

    op.execute("RENAME TABLE entity_macro_exposure TO macro_rolling_exposures")
    op.add_column("macro_rolling_exposures", sa.Column("hypothesis_id", sa.CHAR(36), nullable=True))
    op.add_column("macro_rolling_exposures", sa.Column("factor_code", sa.String(64), nullable=True))
    op.add_column("macro_rolling_exposures", sa.Column("hypothesis_status", sa.String(32), nullable=True))
    op.add_column("macro_rolling_exposures", sa.Column("rolling_corr_60", sa.Double(), nullable=True))
    op.add_column("macro_rolling_exposures", sa.Column("rolling_corr_252", sa.Double(), nullable=True))
    op.add_column("macro_rolling_exposures", sa.Column("newey_west_se", sa.Double(), nullable=True))
    op.add_column("macro_rolling_exposures", sa.Column("newey_west_t", sa.Double(), nullable=True))
    op.add_column("macro_rolling_exposures", sa.Column("newey_west_p", sa.Double(), nullable=True))
    op.add_column("macro_rolling_exposures", sa.Column("fdr_q_value", sa.Double(), nullable=True))
    op.add_column("macro_rolling_exposures", sa.Column("structural_break_ok", sa.Boolean(), nullable=True))
    op.add_column("macro_rolling_exposures", sa.Column("policy_details_json", sa.JSON(), nullable=True))
    op.add_column("macro_rolling_exposures", sa.Column("input_window_hash", sa.String(64), nullable=True))
    op.execute("UPDATE macro_rolling_exposures SET factor_code = factor_id WHERE factor_code IS NULL")

    op.create_table(
        "macro_factors",
        sa.Column("factor_id", sa.CHAR(36), primary_key=True),
        sa.Column("factor_code", sa.String(64), nullable=False, unique=True),
        sa.Column("factor_name", sa.String(128), nullable=False),
        sa.Column("factor_category", sa.String(32), nullable=False),
        sa.Column("measurement_unit", sa.String(32), nullable=False),
        sa.Column("source_provider", sa.String(64), nullable=False),
        sa.Column("source_series_id", sa.String(64), nullable=False),
        sa.Column("source_timezone", sa.String(64), nullable=False),
        sa.Column("frequency", sa.String(16), nullable=False),
        sa.Column("market_calendar", sa.String(16), nullable=False),
        sa.Column("transformation_method", sa.String(32), nullable=False),
        sa.Column("publication_lag_days", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("is_active", sa.Boolean(), nullable=False, server_default=sa.text("1")),
        sa.Column("created_at", dt6, nullable=False, server_default=utc_now),
        sa.CheckConstraint(
            "factor_category IN ('COMMODITY', 'CURRENCY', 'INTEREST_RATE', "
            "'MARKET_INDEX', 'POLICY', 'REVENUE_GEOGRAPHY')",
            name="ck_mf_category",
        ),
        sa.CheckConstraint(
            "frequency IN ('DAILY', 'WEEKLY', 'MONTHLY', 'QUARTERLY', 'EVENT_DRIVEN')",
            name="ck_mf_frequency",
        ),
        sa.CheckConstraint(
            "transformation_method IN ('SIMPLE_RETURN', 'LOG_RETURN', 'FIRST_DIFF', 'PCT_CHANGE', 'LEVEL')",
            name="ck_mf_transform",
        ),
        sa.CheckConstraint("publication_lag_days >= 0", name="ck_mf_lag"),
        mysql_engine="InnoDB",
        mysql_charset="utf8mb4",
    )
    op.create_index("ix_mf_category_active", "macro_factors", ["factor_category", "is_active"])

    op.execute(
        """
        INSERT INTO macro_factors (
            factor_id, factor_code, factor_name, factor_category, measurement_unit,
            source_provider, source_series_id, source_timezone, frequency,
            market_calendar, transformation_method, publication_lag_days, is_active, created_at
        )
        SELECT
            UUID(),
            s.factor_id,
            s.name,
            CASE
                WHEN s.factor_id IN ('BRENT_CRUDE') THEN 'COMMODITY'
                WHEN s.factor_id IN ('USD_INR', 'DXY_INDEX') THEN 'CURRENCY'
                WHEN s.factor_id IN ('US_10Y_YIELD', 'US_3M_TBILL', 'US_HY_SPREAD') THEN 'INTEREST_RATE'
                WHEN s.factor_id IN ('US_CPI_INDEX') THEN 'POLICY'
                ELSE 'MARKET_INDEX'
            END,
            s.units,
            s.source_provider,
            s.source_ticker,
            CASE WHEN s.market = 'IN' THEN 'Asia/Kolkata' ELSE 'America/New_York' END,
            s.frequency,
            CASE WHEN s.market = 'IN' THEN 'XNSE' ELSE 'XNYS' END,
            CASE
                WHEN s.factor_id IN ('US_10Y_YIELD', 'US_3M_TBILL', 'US_HY_SPREAD') THEN 'FIRST_DIFF'
                ELSE 'SIMPLE_RETURN'
            END,
            s.publication_lag_days,
            1,
            s.created_at_utc
        FROM macro_factor_series s
        ON DUPLICATE KEY UPDATE factor_name = VALUES(factor_name)
        """
    )

    op.add_column("macro_factor_observations", sa.Column("observation_id", sa.CHAR(36), nullable=True))
    op.add_column("macro_factor_observations", sa.Column("factor_code", sa.String(64), nullable=True))
    op.add_column("macro_factor_observations", sa.Column("observation_value", sa.Numeric(20, 8), nullable=True))
    op.add_column("macro_factor_observations", sa.Column("market_close_utc", dt6, nullable=True))
    op.add_column("macro_factor_observations", sa.Column("source_published_at_utc", dt6, nullable=True))
    op.add_column("macro_factor_observations", sa.Column("source_record_id", sa.String(128), nullable=True))
    op.add_column(
        "macro_factor_observations",
        sa.Column("revision_number", sa.Integer(), nullable=False, server_default=sa.text("1")),
    )
    op.add_column("macro_factor_observations", sa.Column("source_provider", sa.String(64), nullable=True))
    op.add_column(
        "macro_factor_observations",
        sa.Column("data_quality_status", sa.String(32), nullable=False, server_default=sa.text("'VERIFIED'")),
    )

    op.execute(
        """
        UPDATE macro_factor_observations o
        JOIN macro_factor_series s ON s.factor_id = o.factor_id
        SET
            o.observation_id = COALESCE(o.observation_id, o.obs_id),
            o.factor_code = COALESCE(o.factor_code, o.factor_id),
            o.observation_value = COALESCE(o.observation_value, o.value),
            o.source_published_at_utc = COALESCE(o.source_published_at_utc, o.published_at_utc),
            o.source_record_id = COALESCE(
                o.source_record_id,
                CONCAT(o.factor_id, '|', DATE_FORMAT(o.observation_date, '%Y-%m-%d'), '|r', o.revision_number)
            ),
            o.source_provider = COALESCE(o.source_provider, s.source_provider),
            o.data_quality_status = CASE WHEN o.is_missing = 1 THEN 'MISSING' ELSE 'VERIFIED' END
        """
    )

    op.alter_column("macro_factor_observations", "observation_id", existing_type=sa.CHAR(36), nullable=False)
    op.alter_column("macro_factor_observations", "factor_code", existing_type=sa.String(64), nullable=False)
    op.alter_column("macro_factor_observations", "source_published_at_utc", existing_type=dt6, nullable=False)
    op.alter_column("macro_factor_observations", "source_record_id", existing_type=sa.String(128), nullable=False)
    op.alter_column("macro_factor_observations", "source_provider", existing_type=sa.String(64), nullable=False)

    op.create_unique_constraint("uq_macro_obs_observation_id", "macro_factor_observations", ["observation_id"])
    op.create_check_constraint("ck_macro_obs_revision", "macro_factor_observations", "revision_number >= 1")
    op.create_check_constraint(
        "ck_macro_obs_dq_status",
        "macro_factor_observations",
        "data_quality_status IN ('VERIFIED', 'MISSING', 'PROVISIONAL', 'REVISED', 'STALE')",
    )
    op.drop_constraint("uq_macro_obs_idempotent", "macro_factor_observations", type_="unique")
    op.create_unique_constraint(
        "uq_macro_obs_vintage",
        "macro_factor_observations",
        ["factor_id", "observation_date", "revision_number", "source_provider"],
    )
    op.create_index(
        "ix_macro_obs_code_pub",
        "macro_factor_observations",
        ["factor_code", "source_published_at_utc", "revision_number"],
    )

    op.execute(
        """
        CREATE TRIGGER trg_macro_obs_defaults_bi
        BEFORE INSERT ON macro_factor_observations
        FOR EACH ROW
        BEGIN
            IF NEW.observation_id IS NULL OR NEW.observation_id = '' THEN
                SET NEW.observation_id = NEW.obs_id;
            END IF;
            IF NEW.factor_code IS NULL OR NEW.factor_code = '' THEN
                SET NEW.factor_code = NEW.factor_id;
            END IF;
            IF NEW.observation_value IS NULL THEN
                SET NEW.observation_value = NEW.value;
            END IF;
            IF NEW.source_published_at_utc IS NULL THEN
                SET NEW.source_published_at_utc = NEW.published_at_utc;
            END IF;
            IF NEW.revision_number IS NULL OR NEW.revision_number < 1 THEN
                SET NEW.revision_number = 1;
            END IF;
            IF NEW.source_record_id IS NULL OR NEW.source_record_id = '' THEN
                SET NEW.source_record_id = CONCAT(
                    NEW.factor_id, '|', DATE_FORMAT(NEW.observation_date, '%Y-%m-%d'), '|r', NEW.revision_number
                );
            END IF;
            IF NEW.source_provider IS NULL OR NEW.source_provider = '' THEN
                SET NEW.source_provider = COALESCE(
                    (SELECT s.source_provider FROM macro_factor_series s WHERE s.factor_id = NEW.factor_id LIMIT 1),
                    'unknown'
                );
            END IF;
            IF NEW.data_quality_status IS NULL OR NEW.data_quality_status = '' THEN
                SET NEW.data_quality_status = IF(NEW.is_missing = 1, 'MISSING', 'VERIFIED');
            END IF;
        END
        """
    )

    op.create_table(
        "entity_macro_exposure",
        sa.Column("exposure_id", sa.CHAR(36), primary_key=True),
        sa.Column(
            "entity_id",
            sa.CHAR(36),
            sa.ForeignKey("entities.entity_id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column(
            "factor_code",
            sa.String(64),
            sa.ForeignKey("macro_factors.factor_code", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("exposure_category", sa.String(32), nullable=False),
        sa.Column("valid_from", dt6, nullable=False),
        sa.Column("valid_to", dt6, nullable=False),
        sa.Column("expected_sign", sa.SmallInteger(), nullable=False),
        sa.Column("revenue_share_pct", sa.Numeric(8, 4), nullable=True),
        sa.Column("exposure_weight", sa.Numeric(10, 6), nullable=True),
        sa.Column("reported_currency", sa.String(16), nullable=True),
        sa.Column("reporting_period", sa.String(32), nullable=True),
        sa.Column("normalization_method", sa.String(64), nullable=True),
        sa.Column("hypothesis_description", sa.Text(), nullable=False),
        sa.Column("evidence_source_ref", sa.String(512), nullable=False),
        sa.Column("evidence_published_at_utc", dt6, nullable=False),
        sa.Column("hypothesis_status", sa.String(32), nullable=False, server_default=sa.text("'PENDING'")),
        sa.Column("rule_version", sa.String(32), nullable=False),
        sa.Column("created_at", dt6, nullable=False, server_default=utc_now),
        sa.CheckConstraint("valid_to > valid_from", name="ck_eme_interval"),
        sa.CheckConstraint("expected_sign IN (-1, 0, 1)", name="ck_eme_expected_sign"),
        sa.CheckConstraint(
            "revenue_share_pct IS NULL OR (revenue_share_pct >= 0 AND revenue_share_pct <= 100)",
            name="ck_eme_rev_share",
        ),
        sa.CheckConstraint(
            "exposure_category IN ('REVENUE', 'COST', 'CURRENCY', 'INTEREST_RATE', "
            "'COMMODITY', 'POLICY', 'GEOGRAPHY', 'MARKET_BETA')",
            name="ck_eme_category",
        ),
        sa.CheckConstraint(
            "hypothesis_status IN ('CONFIRMED', 'REFUTED', 'INSUFFICIENT_DATA', 'UNSTABLE', 'PENDING')",
            name="ck_eme_status",
        ),
        mysql_engine="InnoDB",
        mysql_charset="utf8mb4",
    )
    op.create_index("ix_eme_entity_factor", "entity_macro_exposure", ["entity_id", "factor_code"])
    op.create_index("ix_eme_status", "entity_macro_exposure", ["hypothesis_status", "exposure_category"])
    op.execute(
        "ALTER TABLE entity_macro_exposure "
        "ADD PERIOD FOR exposure_period (valid_from, valid_to), "
        "ADD UNIQUE KEY uq_entity_macro_exposure_period (entity_id, factor_code, exposure_period WITHOUT OVERLAPS)"
    )


def downgrade() -> None:
    op.drop_table("entity_macro_exposure")
    op.execute("DROP TRIGGER IF EXISTS trg_macro_obs_defaults_bi")
    op.drop_index("ix_macro_obs_code_pub", "macro_factor_observations")
    op.drop_constraint("uq_macro_obs_vintage", "macro_factor_observations", type_="unique")
    op.drop_constraint("ck_macro_obs_dq_status", "macro_factor_observations", type_="check")
    op.drop_constraint("ck_macro_obs_revision", "macro_factor_observations", type_="check")
    op.drop_constraint("uq_macro_obs_observation_id", "macro_factor_observations", type_="unique")
    op.create_unique_constraint(
        "uq_macro_obs_idempotent",
        "macro_factor_observations",
        ["factor_id", "observation_date", "processing_version"],
    )
    for col in (
        "data_quality_status",
        "source_provider",
        "revision_number",
        "source_record_id",
        "source_published_at_utc",
        "market_close_utc",
        "observation_value",
        "factor_code",
        "observation_id",
    ):
        op.drop_column("macro_factor_observations", col)
    op.drop_table("macro_factors")
    for col in (
        "input_window_hash",
        "policy_details_json",
        "structural_break_ok",
        "fdr_q_value",
        "newey_west_p",
        "newey_west_t",
        "newey_west_se",
        "rolling_corr_252",
        "rolling_corr_60",
        "hypothesis_status",
        "factor_code",
        "hypothesis_id",
    ):
        op.drop_column("macro_rolling_exposures", col)
    op.execute("RENAME TABLE macro_rolling_exposures TO entity_macro_exposure")
