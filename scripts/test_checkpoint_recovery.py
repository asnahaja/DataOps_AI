
# ==========================================
# SECTION 1: IMPORTS & TEST CONFIGURATION
# ==========================================

import json
import subprocess
import sys
import uuid

from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]
RESULT_MARKER = "CHECKPOINT_RESULT="


# ==========================================
# SECTION 2: ISOLATED WORKER PROCESS
# ==========================================

def run_worker(mode: str, thread_id: str, plan_hash: str = "") -> None:
    from datetime import datetime, timezone

    from dataops_ai.graph.builder import (
        get_workflow_snapshot,
        resume_workflow,
        run_quality_rca_workflow,
    )
    from dataops_ai.storage.sample_datasets import generate_sample_datasets
    from dataops_ai.storage.checkpointer import close_checkpointer

    try:
        if mode == "start":
            datasets = generate_sample_datasets()

            result = run_quality_rca_workflow(
                incident_data={
                    "incident_id": thread_id,
                    "pipeline_id": "checkpoint_test_pipeline",
                    "dag_id": "orders_daily",
                    "run_id": f"checkpoint-test-{thread_id}",
                    "task_id": "validate_orders",
                    "failure_type": "duplicate_records",
                    "severity": "HIGH",
                    "error_message": (
                        "Duplicate primary key order_id detected"
                    ),
                },
                dataset_path=datasets["duplicates"],
                table_name=f"checkpoint_{thread_id[-12:].lower()}",
            )

            if not result.get("__interrupt__"):
                raise RuntimeError(
                    "Workflow did not pause for human approval. "
                    f"Final status: {result.get('final_status')}; "
                    f"workflow status: {result.get('workflow_status')}"
                )

            saved_hash = result.get("plan_hash")

            if not saved_hash:
                raise RuntimeError(
                    "Workflow did not produce a remediation plan hash."
                )

            print(
                RESULT_MARKER
                + json.dumps(
                    {
                        "mode": "start",
                        "thread_id": thread_id,
                        "plan_hash": saved_hash,
                        "status": result.get("final_status"),
                    }
                )
            )

        elif mode == "resume":
            snapshot = get_workflow_snapshot(thread_id)

            if not snapshot.values:
                raise RuntimeError(
                    "No checkpointed workflow state was recovered."
                )

            if "await_human_approval" not in snapshot.next:
                raise RuntimeError(
                    f"Workflow is not paused at approval. "
                    f"Next nodes: {snapshot.next}"
                )

            recovered_hash = snapshot.values.get("plan_hash")

            if recovered_hash != plan_hash:
                raise RuntimeError(
                    "Recovered plan hash does not match the original."
                )

            result = resume_workflow(
                thread_id,
                {
                    "approved": False,
                    "operator_id": "checkpoint_recovery_test",
                    "notes": "Rejected to verify safe checkpoint recovery.",
                    "plan_hash": recovered_hash,
                    "decided_at": datetime.now(timezone.utc).isoformat(),
                },
            )

            if result.get("final_status") != "REMEDIATION_REJECTED":
                raise RuntimeError(
                    "Workflow did not finish with the expected rejection "
                    f"status: {result.get('final_status')}"
                )

            print(
                RESULT_MARKER
                + json.dumps(
                    {
                        "mode": "resume",
                        "thread_id": thread_id,
                        "recovered_hash": recovered_hash,
                        "final_status": result.get("final_status"),
                    }
                )
            )

        else:
            raise ValueError(f"Unknown worker mode: {mode}")

    finally:
        close_checkpointer()


# ==========================================
# SECTION 3: TWO-PROCESS RECOVERY TEST
# ==========================================

def run_process(mode: str, thread_id: str, plan_hash: str = "") -> dict:
    command = [
        sys.executable,
        str(Path(__file__).resolve()),
        "--worker",
        mode,
        thread_id,
        plan_hash,
    ]

    completed = subprocess.run(
        command,
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )

    if completed.returncode != 0:
        raise RuntimeError(
            f"{mode} process failed.\n"
            f"STDOUT:\n{completed.stdout}\n"
            f"STDERR:\n{completed.stderr}"
        )

    result_lines = [
        line
        for line in completed.stdout.splitlines()
        if line.startswith(RESULT_MARKER)
    ]

    if not result_lines:
        raise RuntimeError(
            f"{mode} process returned no result.\n"
            f"STDOUT:\n{completed.stdout}\n"
            f"STDERR:\n{completed.stderr}"
        )

    return json.loads(result_lines[-1][len(RESULT_MARKER):])


def run_recovery_test() -> dict:
    thread_id = f"INC-CHECKPOINT-{uuid.uuid4().hex[:12].upper()}"

    print("Process A: starting workflow and saving checkpoint...")

    started = run_process("start", thread_id)

    print("Process A completed. Its process has exited.")
    print("Process B: recovering checkpoint and resuming workflow...")

    resumed = run_process(
        "resume",
        thread_id,
        started["plan_hash"],
    )

    if resumed["recovered_hash"] != started["plan_hash"]:
        raise RuntimeError("Plan hash changed across process restart.")

    return {
        "result": "PASS",
        "thread_id": thread_id,
        "process_a": started,
        "process_b": resumed,
        "verified": [
            "Workflow interrupted for approval",
            "Checkpoint persisted in PostgreSQL",
            "Checkpoint recovered in a separate process",
            "Remediation plan hash preserved",
            "Workflow successfully resumed",
            "Rejection completed without executing remediation",
        ],
    }


# ==========================================
# SECTION 4: SCRIPT ENTRY POINT
# ==========================================

if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--worker":
        run_worker(
            mode=sys.argv[2],
            thread_id=sys.argv[3],
            plan_hash=sys.argv[4] if len(sys.argv) > 4 else "",
        )
    else:
        print(json.dumps(run_recovery_test(), indent=2))
