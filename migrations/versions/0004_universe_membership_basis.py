"""add membership_basis to universe_membership for index vs research sample provenance

Revision ID: 0004_universe_membership_basis
Revises: 0003_pillar2_exchange_calendar
Create Date: 2026-12-29 20:30:00+00:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0004_universe_membership_basis"
down_revision: str | Sequence[str] | None = "0003_pillar2_exchange_calendar"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "universe_membership",
        sa.Column(
            "membership_basis",
            sa.String(64),
            nullable=False,
            server_default="SELECTED_RESEARCH_SAMPLE",
        ),
    )
    op.create_check_constraint(
        "ck_universe_basis",
        "universe_membership",
        "membership_basis IN ('CURRENT_INDEX_CONSTITUENT', 'HISTORICAL_INDEX_CONSTITUENT', 'SELECTED_RESEARCH_SAMPLE')",
    )


def downgrade() -> None:
    op.execute("ALTER TABLE universe_membership DROP CONSTRAINT ck_universe_basis")
    op.drop_column("universe_membership", "membership_basis")
