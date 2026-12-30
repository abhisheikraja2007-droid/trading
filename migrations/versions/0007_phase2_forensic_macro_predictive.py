"""create phase 2 forensic, macro, and predictive tables

Revision ID: 0007_phase2_forensic_macro_predictive
Revises: 0006_pillar5_event_study_results
Create Date: 2026-12-30 06:20:00+00:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import mysql

revision: str = "0007_phase2_core"
down_revision: str | Sequence[str] | None = "0006_pillar5_event_study_results"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    dt6 = mysql.DATETIME(fsp=6)
    utc_now = sa.text("UTC_TIMESTAMP(6)")

    op.create_table(
        "forensic_rule_versions",
        sa.Column("rule_uid", sa.CHAR(36), primary_key=True),
        sa.Column("rule_id", sa.String(64), nullable=False),
        sa.Column("rule_version", sa.String(32), nullable=False),
        sa.Column("market", sa.String(8), nullable=False),
        sa.Column("category", sa.String(32), nullable=False),
        sa.Column("severity", sa.String(16), nullable=False),
        sa.Column("description", sa.Text(), nullable=False),
        sa.Column("parameters_json", sa.JSON(), nullable=False),
        sa.Column("valid_from", dt6, nullable=False),
        sa.Column("valid_to", dt6, nullable=False),
        sa.Column("is_active", sa.Boolean(), nullable=False, server_default=sa.text("1")),
        sa.Column("created_at_utc", dt6, nullable=False, server_default=utc_now),
        sa.CheckConstraint("valid_to > valid_from", name="ck_forensic_rules_interval"),
        sa.CheckConstraint("market IN ('US', 'IN', 'ALL')", name="ck_forensic_rules_market"),
        sa.CheckConstraint(
            "category IN ('RESTATEMENT', 'LATE_FILING', 'AUDITOR', 'ACCRUALS_XBRL', "
            "'INSIDER_PLEDGE', 'GOVERNANCE', 'RATING_DISTRESS')",
            name="ck_forensic_rules_category",
        ),
        sa.CheckConstraint(
            "severity IN ('LOW', 'MEDIUM', 'HIGH', 'CRITICAL')",
            name="ck_forensic_rules_severity",
        ),
        sa.UniqueConstraint("rule_id", "rule_version", name="uq_forensic_rule_version"),
        mysql_engine="InnoDB",
        mysql_charset="utf8mb4",
    )
    op.create_index("ix_forensic_rules_market_cat", "forensic_rule_versions", ["market", "category"])
    op.execute(
        "ALTER TABLE forensic_rule_versions "
        "ADD PERIOD FOR app_period (valid_from, valid_to), "
        "ADD UNIQUE KEY uq_forensic_rule_no_overlap (rule_id, app_period WITHOUT OVERLAPS)"
    )

    op.create_table(
        "forensic_flags",
        sa.Column("flag_id", sa.CHAR(36), primary_key=True),
        sa.Column(
            "entity_id",
            sa.CHAR(36),
            sa.ForeignKey("entities.entity_id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column(
            "filing_id",
            sa.CHAR(36),
            sa.ForeignKey("filings.filing_id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column("market", sa.String(8), nullable=False),
        sa.Column("exchange", sa.String(16), nullable=False),
        sa.Column("rule_id", sa.String(64), nullable=False),
        sa.Column("rule_version", sa.String(32), nullable=False),
        sa.Column("category", sa.String(32), nullable=False),
        sa.Column("severity", sa.String(16), nullable=False),
        sa.Column("score", sa.Numeric(12, 6), nullable=True),
        sa.Column("source_published_at", dt6, nullable=False),
        sa.Column("source_timezone", sa.String(64), nullable=False),
        sa.Column("published_at_utc", dt6, nullable=False),
        sa.Column("next_exec_session_open_utc", dt6, nullable=False),
        sa.Column("reporting_period_end", sa.Date(), nullable=True),
        sa.Column("source_provider", sa.String(64), nullable=False),
        sa.Column("source_record_id", sa.String(192), nullable=False),
        sa.Column("evidence_summary", sa.Text(), nullable=False),
        sa.Column("evidence_json", sa.JSON(), nullable=False),
        sa.Column("raw_payload_reference", sa.Text(), nullable=False),
        sa.Column("payload_sha256", sa.String(64), nullable=False),
        sa.Column("retrieved_at_utc", dt6, nullable=False, server_default=utc_now),
        sa.Column("detection_status", sa.String(32), nullable=False, server_default=sa.text("'TRIGGERED'")),
        sa.CheckConstraint("market IN ('US', 'IN')", name="ck_forensic_flags_market"),
        sa.CheckConstraint(
            "next_exec_session_open_utc >= published_at_utc",
            name="ck_forensic_flags_no_lookahead",
        ),
        sa.CheckConstraint(
            "severity IN ('LOW', 'MEDIUM', 'HIGH', 'CRITICAL')",
            name="ck_forensic_flags_severity",
        ),
        sa.CheckConstraint(
            "detection_status IN ('TRIGGERED', 'INDETERMINATE_MISSING_DATA', 'CLEARED')",
            name="ck_forensic_flags_status",
        ),
        sa.UniqueConstraint(
            "entity_id",
            "rule_id",
            "rule_version",
            "source_provider",
            "source_record_id",
            name="uq_forensic_flags_idempotent",
        ),
        mysql_engine="InnoDB",
        mysql_charset="utf8mb4",
    )
    op.create_index("ix_forensic_flags_entity_exec", "forensic_flags", ["entity_id", "next_exec_session_open_utc"])
    op.create_index("ix_forensic_flags_rule_cat", "forensic_flags", ["rule_id", "category", "severity"])

    op.create_table(
        "macro_factor_series",
        sa.Column("factor_id", sa.String(64), primary_key=True),
        sa.Column("name", sa.String(128), nullable=False),
        sa.Column("market", sa.String(16), nullable=False),
        sa.Column("frequency", sa.String(16), nullable=False),
        sa.Column("units", sa.String(32), nullable=False),
        sa.Column("source_provider", sa.String(64), nullable=False),
        sa.Column("source_ticker", sa.String(64), nullable=False),
        sa.Column("publication_lag_days", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("created_at_utc", dt6, nullable=False, server_default=utc_now),
        sa.CheckConstraint("market IN ('US', 'IN', 'GLOBAL')", name="ck_macro_series_market"),
        sa.CheckConstraint("frequency IN ('DAILY', 'MONTHLY')", name="ck_macro_series_freq"),
        sa.CheckConstraint("publication_lag_days >= 0", name="ck_macro_series_lag"),
        mysql_engine="InnoDB",
        mysql_charset="utf8mb4",
    )

    op.create_table(
        "macro_factor_observations",
        sa.Column("obs_id", sa.CHAR(36), primary_key=True),
        sa.Column(
            "factor_id",
            sa.String(64),
            sa.ForeignKey("macro_factor_series.factor_id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("observation_date", sa.Date(), nullable=False),
        sa.Column("value", sa.Numeric(20, 8), nullable=True),
        sa.Column("return_1d", sa.Double(), nullable=True),
        sa.Column("source_published_at", dt6, nullable=False),
        sa.Column("source_timezone", sa.String(64), nullable=False),
        sa.Column("published_at_utc", dt6, nullable=False),
        sa.Column("retrieved_at_utc", dt6, nullable=False, server_default=utc_now),
        sa.Column("raw_payload_reference", sa.Text(), nullable=False),
        sa.Column("payload_sha256", sa.String(64), nullable=False),
        sa.Column("is_missing", sa.Boolean(), nullable=False, server_default=sa.text("0")),
        sa.Column("processing_version", sa.String(32), nullable=False),
        sa.UniqueConstraint(
            "factor_id",
            "observation_date",
            "processing_version",
            name="uq_macro_obs_idempotent",
        ),
        mysql_engine="InnoDB",
        mysql_charset="utf8mb4",
    )
    op.create_index("ix_macro_obs_factor_pub", "macro_factor_observations", ["factor_id", "published_at_utc"])
    op.create_index("ix_macro_obs_date", "macro_factor_observations", ["observation_date"])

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
            "factor_id",
            sa.String(64),
            sa.ForeignKey("macro_factor_series.factor_id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("exchange", sa.String(16), nullable=False),
        sa.Column("window_sessions", sa.Integer(), nullable=False),
        sa.Column("as_of_date", sa.Date(), nullable=False),
        sa.Column("as_of_utc", dt6, nullable=False),
        sa.Column("valid_from", dt6, nullable=False),
        sa.Column("valid_to", dt6, nullable=False),
        sa.Column("sample_size", sa.Integer(), nullable=False),
        sa.Column("rolling_corr", sa.Double(), nullable=True),
        sa.Column("rolling_beta", sa.Double(), nullable=True),
        sa.Column("beta_std_error", sa.Double(), nullable=True),
        sa.Column("t_statistic", sa.Double(), nullable=True),
        sa.Column("p_value", sa.Double(), nullable=True),
        sa.Column("r_squared", sa.Double(), nullable=True),
        sa.Column("is_significant_5pct", sa.Boolean(), nullable=True),
        sa.Column("exposure_status", sa.String(32), nullable=False),
        sa.Column("calculation_version", sa.String(32), nullable=False),
        sa.Column("computed_at_utc", dt6, nullable=False, server_default=utc_now),
        sa.Column("lineage_json", sa.JSON(), nullable=False),
        sa.CheckConstraint("valid_to > valid_from", name="ck_macro_exp_interval"),
        sa.CheckConstraint("window_sessions > 0", name="ck_macro_exp_window"),
        sa.CheckConstraint(
            "exposure_status IN ('COMPUTED', 'INSUFFICIENT_HISTORY', 'MISSING_FACTOR_DATA')",
            name="ck_macro_exp_status",
        ),
        mysql_engine="InnoDB",
        mysql_charset="utf8mb4",
    )
    op.create_index("ix_macro_exp_entity_asof", "entity_macro_exposure", ["entity_id", "as_of_utc"])
    op.create_index("ix_macro_exp_factor_asof", "entity_macro_exposure", ["factor_id", "as_of_utc"])
    op.execute(
        "ALTER TABLE entity_macro_exposure "
        "ADD PERIOD FOR app_period (valid_from, valid_to), "
        "ADD UNIQUE KEY uq_macro_exp_no_overlap "
        "(entity_id, factor_id, window_sessions, calculation_version, app_period WITHOUT OVERLAPS)"
    )

    op.create_table(
        "predictive_validation_runs",
        sa.Column("run_id", sa.CHAR(36), primary_key=True),
        sa.Column("run_name", sa.String(128), nullable=False),
        sa.Column("target_name", sa.String(32), nullable=False),
        sa.Column("horizon_days", sa.Integer(), nullable=False),
        sa.Column("model_family", sa.String(32), nullable=False),
        sa.Column("purge_sessions", sa.Integer(), nullable=False),
        sa.Column("embargo_sessions", sa.Integer(), nullable=False),
        sa.Column("min_train_events", sa.Integer(), nullable=False),
        sa.Column("feature_spec_version", sa.String(32), nullable=False),
        sa.Column("calculation_version", sa.String(32), nullable=False),
        sa.Column("overall_metrics_json", sa.JSON(), nullable=False),
        sa.Column("leakage_audit_passed", sa.Boolean(), nullable=False, server_default=sa.text("0")),
        sa.Column("leakage_audit_json", sa.JSON(), nullable=False),
        sa.Column("status", sa.String(32), nullable=False, server_default=sa.text("'COMPLETED'")),
        sa.Column("created_at_utc", dt6, nullable=False, server_default=utc_now),
        sa.CheckConstraint("purge_sessions >= 30", name="ck_pred_run_purge"),
        sa.CheckConstraint("embargo_sessions >= 30", name="ck_pred_run_embargo"),
        sa.CheckConstraint("model_family IN ('OLS_LINEAR', 'LOGIT_BINARY')", name="ck_pred_run_model"),
        mysql_engine="InnoDB",
        mysql_charset="utf8mb4",
    )
    op.create_index("ix_pred_run_target_created", "predictive_validation_runs", ["target_name", "created_at_utc"])

    op.create_table(
        "predictive_fold_results",
        sa.Column("fold_id", sa.CHAR(36), primary_key=True),
        sa.Column(
            "run_id",
            sa.CHAR(36),
            sa.ForeignKey("predictive_validation_runs.run_id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("fold_index", sa.Integer(), nullable=False),
        sa.Column("train_start_utc", dt6, nullable=False),
        sa.Column("train_end_utc", dt6, nullable=False),
        sa.Column("purge_end_utc", dt6, nullable=False),
        sa.Column("test_start_utc", dt6, nullable=False),
        sa.Column("test_end_utc", dt6, nullable=False),
        sa.Column("n_train_raw", sa.Integer(), nullable=False),
        sa.Column("n_purged", sa.Integer(), nullable=False),
        sa.Column("n_train_effective", sa.Integer(), nullable=False),
        sa.Column("n_test", sa.Integer(), nullable=False),
        sa.Column("metrics_json", sa.JSON(), nullable=False),
        sa.Column("coefficients_json", sa.JSON(), nullable=False),
        sa.CheckConstraint(
            "train_start_utc < train_end_utc AND train_end_utc <= purge_end_utc "
            "AND purge_end_utc <= test_start_utc AND test_start_utc < test_end_utc",
            name="ck_pred_fold_chrono",
        ),
        sa.UniqueConstraint("run_id", "fold_index", name="uq_pred_fold_run_idx"),
        mysql_engine="InnoDB",
        mysql_charset="utf8mb4",
    )

    op.create_table(
        "predictive_predictions",
        sa.Column("pred_id", sa.CHAR(36), primary_key=True),
        sa.Column(
            "run_id",
            sa.CHAR(36),
            sa.ForeignKey("predictive_validation_runs.run_id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("fold_index", sa.Integer(), nullable=False),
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
        sa.Column("market", sa.String(8), nullable=False),
        sa.Column("event_anchor_utc", dt6, nullable=False),
        sa.Column("horizon_days", sa.Integer(), nullable=False),
        sa.Column("y_true", sa.Double(), nullable=True),
        sa.Column("y_pred", sa.Double(), nullable=False),
        sa.Column("y_prob", sa.Double(), nullable=True),
        sa.Column("features_as_of_utc", dt6, nullable=False),
        sa.Column("features_json", sa.JSON(), nullable=False),
        sa.CheckConstraint("features_as_of_utc <= event_anchor_utc", name="ck_pred_features_no_leak"),
        sa.UniqueConstraint("run_id", "event_id", "horizon_days", name="uq_pred_event_horizon"),
        mysql_engine="InnoDB",
        mysql_charset="utf8mb4",
    )
    op.create_index("ix_pred_run_fold", "predictive_predictions", ["run_id", "fold_index"])


def downgrade() -> None:
    op.drop_table("predictive_predictions")
    op.drop_table("predictive_fold_results")
    op.drop_table("predictive_validation_runs")
    op.drop_table("entity_macro_exposure")
    op.drop_table("macro_factor_observations")
    op.drop_table("macro_factor_series")
    op.drop_table("forensic_flags")
    op.drop_table("forensic_rule_versions")
