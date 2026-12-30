from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0010_step3_validation"
down_revision: str | None = "0009_step2_macro"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "validation_experiment_runs",
        sa.Column("run_id", sa.CHAR(length=36), nullable=False),
        sa.Column("experiment_code", sa.String(length=32), nullable=False),
        sa.Column("model_type", sa.String(length=32), nullable=False),
        sa.Column("target_name", sa.String(length=32), nullable=False),
        sa.Column("horizon_days", sa.Integer(), nullable=False),
        sa.Column("embargo_sessions", sa.Integer(), nullable=False),
        sa.Column("min_train_events", sa.Integer(), nullable=False),
        sa.Column("feature_spec_version", sa.String(length=32), nullable=False),
        sa.Column("calculation_version", sa.String(length=32), nullable=False),
        sa.Column("feature_names_json", sa.JSON(), nullable=False),
        sa.Column("feature_registry_json", sa.JSON(), nullable=False),
        sa.Column("aggregate_metrics_json", sa.JSON(), nullable=False),
        sa.Column("baseline_comparison_json", sa.JSON(), nullable=False),
        sa.Column("leakage_audit_passed", sa.Boolean(), nullable=False),
        sa.Column("leakage_audit_json", sa.JSON(), nullable=False),
        sa.Column(
            "created_at_utc",
            sa.DateTime(timezone=False).with_variant(sa.dialects.mysql.DATETIME(fsp=6), "mysql", "mariadb"),
            server_default=sa.text("utc_timestamp(6)"),
            nullable=False,
        ),
        sa.CheckConstraint("horizon_days >= 1", name="ck_val_exp_horizon"),
        sa.CheckConstraint("embargo_sessions >= 0", name="ck_val_exp_embargo"),
        sa.CheckConstraint(
            "model_type IN ('ZERO_BASELINE', 'HIST_MEAN_BASELINE', 'RIDGE', 'LOGIT_BINARY')",
            name="ck_val_exp_model_type",
        ),
        sa.PrimaryKeyConstraint("run_id"),
    )
    op.create_index(
        "ix_val_exp_code_created",
        "validation_experiment_runs",
        ["experiment_code", "created_at_utc"],
        unique=False,
    )

    op.create_table(
        "validation_fold_results",
        sa.Column("fold_id", sa.CHAR(length=36), nullable=False),
        sa.Column("run_id", sa.CHAR(length=36), nullable=False),
        sa.Column("fold_index", sa.Integer(), nullable=False),
        sa.Column(
            "train_start_utc",
            sa.DateTime(timezone=False).with_variant(sa.dialects.mysql.DATETIME(fsp=6), "mysql", "mariadb"),
            nullable=False,
        ),
        sa.Column(
            "train_end_utc",
            sa.DateTime(timezone=False).with_variant(sa.dialects.mysql.DATETIME(fsp=6), "mysql", "mariadb"),
            nullable=False,
        ),
        sa.Column(
            "purge_cutoff_utc",
            sa.DateTime(timezone=False).with_variant(sa.dialects.mysql.DATETIME(fsp=6), "mysql", "mariadb"),
            nullable=False,
        ),
        sa.Column(
            "embargo_end_utc",
            sa.DateTime(timezone=False).with_variant(sa.dialects.mysql.DATETIME(fsp=6), "mysql", "mariadb"),
            nullable=False,
        ),
        sa.Column(
            "test_start_utc",
            sa.DateTime(timezone=False).with_variant(sa.dialects.mysql.DATETIME(fsp=6), "mysql", "mariadb"),
            nullable=False,
        ),
        sa.Column(
            "test_end_utc",
            sa.DateTime(timezone=False).with_variant(sa.dialects.mysql.DATETIME(fsp=6), "mysql", "mariadb"),
            nullable=False,
        ),
        sa.Column("n_train_raw", sa.Integer(), nullable=False),
        sa.Column("n_purged", sa.Integer(), nullable=False),
        sa.Column("n_embargoed", sa.Integer(), nullable=False),
        sa.Column("n_train_effective", sa.Integer(), nullable=False),
        sa.Column("n_test", sa.Integer(), nullable=False),
        sa.Column("n_positive", sa.Integer(), nullable=False),
        sa.Column("n_negative", sa.Integer(), nullable=False),
        sa.Column("metrics_json", sa.JSON(), nullable=False),
        sa.Column("scaler_stats_json", sa.JSON(), nullable=False),
        sa.Column("selected_alpha", sa.Double(), nullable=True),
        sa.Column("coefficients_json", sa.JSON(), nullable=False),
        sa.ForeignKeyConstraint(["run_id"], ["validation_experiment_runs.run_id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("fold_id"),
        sa.UniqueConstraint("run_id", "fold_index", name="uq_val_fold_run_idx"),
        sa.CheckConstraint(
            "train_start_utc < train_end_utc AND train_end_utc <= test_start_utc AND test_start_utc < test_end_utc",
            name="ck_val_fold_chrono",
        ),
    )


def downgrade() -> None:
    op.drop_table("validation_fold_results")
    op.drop_index("ix_val_exp_code_created", table_name="validation_experiment_runs")
    op.drop_table("validation_experiment_runs")
