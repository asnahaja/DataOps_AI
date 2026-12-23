
# ==========================================
# SECTION 1: IMPORTS & CHECKPOINTER DEPENDENCIES
# ==========================================

# Import threading to protect shared resource initialization
import threading

# Import Any for the shared checkpointer reference
from typing import Any

# Import InMemorySaver for local testing without PostgreSQL
from langgraph.checkpoint.memory import InMemorySaver

# Import PostgresSaver for durable workflow checkpoint storage
from langgraph.checkpoint.postgres import PostgresSaver

# Import dict_row for dictionary-based PostgreSQL query results
from psycopg.rows import dict_row

# Import ConnectionPool for reusable PostgreSQL connections
from psycopg_pool import ConnectionPool

# Import validated application settings
from dataops_ai.core.config import settings


# ==========================================
# SECTION 2: SHARED CHECKPOINTER RESOURCES
# ==========================================

# Store the shared PostgreSQL connection pool
_pool: ConnectionPool | None = None

# Store the shared LangGraph checkpointer
_checkpointer: Any = None

# Prevent multiple threads from initializing separate pools
_initialization_lock = threading.Lock()


# ==========================================
# SECTION 3: CHECKPOINTER INITIALIZATION
# ==========================================

# Initialize and return the configured workflow checkpointer
def get_checkpointer() -> Any:

    # Access the shared module-level resources
    global _pool, _checkpointer

    # Return the existing instance without reinitializing it
    if _checkpointer is not None:
        return _checkpointer

    # Protect initialization from concurrent API requests
    with _initialization_lock:

        # Check again after acquiring the lock
        if _checkpointer is not None:
            return _checkpointer

        # Prefer the dedicated LangGraph checkpoint database
        # Fall back to the operational PostgreSQL database
        dsn = (
            settings.langgraph_checkpoint_database_url
            or settings.database_url
        )

        # Use in-memory checkpoints when no database is configured
        if not dsn:
            _checkpointer = InMemorySaver()
            return _checkpointer

        # Create a reusable PostgreSQL connection pool
        _pool = ConnectionPool(
            # Supply the validated database connection URL
            conninfo=dsn,

            # Maintain at least one available connection
            min_size=1,

            # Limit the maximum number of concurrent connections
            max_size=5,

            # Configure PostgreSQL connections for LangGraph
            kwargs={
                "autocommit": True,
                "row_factory": dict_row,
            },

            # Open the pool explicitly after configuration
            open=False,
        )

        try:
            # Open the connection pool and wait until ready
            _pool.open(wait=True)

            # Create the PostgreSQL-backed checkpointer
            _checkpointer = PostgresSaver(_pool)

            # Create the required LangGraph checkpoint tables
            _checkpointer.setup()

        except Exception:
            # Close the pool if initialization fails
            _pool.close()
            _pool = None

            # Propagate the error instead of silently using memory
            raise

        # Return the initialized PostgreSQL checkpointer
        return _checkpointer


# ==========================================
# SECTION 4: CHECKPOINTER RESOURCE CLEANUP
# ==========================================

# Release shared database resources during application shutdown
def close_checkpointer() -> None:

    # Access the shared module-level resources
    global _pool, _checkpointer

    # Protect cleanup from concurrent initialization
    with _initialization_lock:

        # Close the PostgreSQL connection pool if available
        if _pool is not None:
            _pool.close()

        # Reset the shared pool reference
        _pool = None

        # Reset the shared checkpointer reference
        _checkpointer = None
