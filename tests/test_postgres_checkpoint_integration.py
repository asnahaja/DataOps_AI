
# ==========================================
# SECTION 1: IMPORTS & TEST CONFIGURATION
# ==========================================

import json
import subprocess
import sys
from pathlib import Path

import pytest

from dataops_ai.core.config import settings


PROJECT_ROOT = Path(__file__).resolve().parents[1]
RECOVERY_SCRIPT = PROJECT_ROOT / "scripts" / "test_checkpoint_recovery.py"

POSTGRES_CONFIGURED = bool(
    settings.langgraph_checkpoint_database_url or settings.database_url
)


# ==========================================
# SECTION 2: POSTGRESQL CHECKPOINT RECOVERY
# ==========================================

@pytest.mark.skipif(
    not POSTGRES_CONFIGURED,
    reason="PostgreSQL checkpoint integration requires a configured database.",
)
def test_checkpoint_survives_process_restart():
    """Verify an interrupted workflow can be recovered by a new process."""

    completed = subprocess.run(
        [sys.executable, str(RECOVERY_SCRIPT)],
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True,
        timeout=180,
        check=False,
    )

    assert completed.returncode == 0, (
        "Checkpoint recovery subprocess failed.\n"
        f"STDOUT:\n{completed.stdout}\n"
        f"STDERR:\n{completed.stderr}"
    )

    # Extract the JSON result printed after both worker processes finish.
    json_start = completed.stdout.find("{")

    assert json_start >= 0, (
        f"No JSON result found in output:\n{completed.stdout}"
    )

    result, _ = json.JSONDecoder().raw_decode(
        completed.stdout[json_start:]
    )

    assert result["result"] == "PASS"
    assert result["process_a"]["status"] == "AWAITING_APPROVAL"
    assert result["process_b"]["final_status"] == "REMEDIATION_REJECTED"

    assert (
        result["process_a"]["plan_hash"]
        == result["process_b"]["recovered_hash"]
    )

    assert len(result["verified"]) == 6
