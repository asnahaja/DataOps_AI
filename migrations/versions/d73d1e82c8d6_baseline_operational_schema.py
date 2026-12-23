"""Baseline operational schema.

Revision ID: d73d1e82c8d6
"""

from alembic import op

from dataops_ai.core.config import settings
from dataops_ai.storage.postgres_store import PostgresOperationalStore

revision = "d73d1e82c8d6"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Create the operational schema if it does not already exist."""
    store = PostgresOperationalStore(database_url=settings.database_url)
    store.initialize_schema()


def downgrade() -> None:
    """Protect existing operational data from accidental deletion."""
    raise NotImplementedError(
        "The baseline migration is non-reversible; "
        "use a reviewed forward migration for schema changes."
    )
