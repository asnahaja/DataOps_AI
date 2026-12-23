
# ==========================================
# SECTION 1: TEST FIXTURES
# ==========================================

import pytest

from langgraph.checkpoint.memory import InMemorySaver

import dataops_ai.graph.builder as graph_builder


# ==========================================
# SECTION 2: WORKFLOW CHECKPOINT ISOLATION
# ==========================================

@pytest.fixture(autouse=True)
def isolate_workflow_checkpoints(monkeypatch):
    """
    Give each test an isolated checkpointer.

    Multiple graph builds within one test share the same saver,
    allowing interrupt, snapshot retrieval, and resume to work.

    PostgreSQL persistence is tested separately by the
    subprocess integration test.
    """

    test_checkpointer = InMemorySaver()

    monkeypatch.setattr(
        graph_builder,
        "get_checkpointer",
        lambda: test_checkpointer,
    )

    yield
