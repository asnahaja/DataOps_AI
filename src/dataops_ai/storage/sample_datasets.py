# ==========================================
# SECTION 1: IMPORTS & DATASET PATH SETUP
# ==========================================
# Import csv for writing deterministic sample files
import csv
# Import Path for managing D drive data directories
from pathlib import Path

# Import settings and logger from core package
from dataops_ai.core.config import settings
from dataops_ai.core.logging import get_logger

# Initialize module logger for dataset generation
logger = get_logger(__name__)


# ==========================================
# SECTION 2: DETERMINISTIC SAMPLE DATASETS
# ==========================================
# Generate clean and failure-injected sample CSV datasets under data/raw
def generate_sample_datasets(raw_dir: str | Path | None = None) -> dict[str, str]:
    # Resolve target raw data directory on D drive
    target_dir = Path(raw_dir) if raw_dir else Path(settings.app.workspace_root) / "data" / "raw"
    target_dir.mkdir(parents=True, exist_ok=True)

    # Define file paths for baseline and incident test scenarios
    clean_path = target_dir / "orders_clean.csv"
    null_spike_path = target_dir / "orders_null_spike.csv"
    duplicate_path = target_dir / "orders_duplicates.csv"
    schema_drift_path = target_dir / "orders_schema_drift.csv"

    # Write clean baseline orders dataset
    with clean_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(["order_id", "customer_id", "amount", "currency", "order_date"])
        writer.writerow(["ORD-1001", "CUST-01", "120.50", "USD", "2026-12-10"])
        writer.writerow(["ORD-1002", "CUST-02", "85.00", "USD", "2026-12-10"])
        writer.writerow(["ORD-1003", "CUST-03", "240.00", "USD", "2026-12-11"])

    # Write null-spike scenario dataset (missing amounts)
    with null_spike_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(["order_id", "customer_id", "amount", "currency", "order_date"])
        writer.writerow(["ORD-2001", "CUST-01", "", "USD", "2026-12-11"])
        writer.writerow(["ORD-2002", "CUST-02", "", "USD", "2026-12-11"])
        writer.writerow(["ORD-2003", "CUST-03", "95.00", "USD", "2026-12-11"])

    # Write duplicate primary-key scenario dataset
    with duplicate_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(["order_id", "customer_id", "amount", "currency", "order_date"])
        writer.writerow(["ORD-3001", "CUST-01", "150.00", "USD", "2026-12-11"])
        writer.writerow(["ORD-3001", "CUST-01", "150.00", "USD", "2026-12-11"])
        writer.writerow(["ORD-3002", "CUST-02", "60.00", "USD", "2026-12-11"])

    # Write schema-drift scenario dataset (string in numeric amount + extra column)
    with schema_drift_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(["order_id", "customer_id", "amount", "currency", "order_date", "promo_tag"])
        writer.writerow(["ORD-4001", "CUST-01", "INVALID_AMT", "USD", "2026-12-11", "WINTER"])
        writer.writerow(["ORD-4002", "CUST-02", "110.00", "USD", "2026-12-11", "NONE"])

    # Log generated file paths
    logger.info("Generated deterministic sample datasets", extra={"event_type": "sample_data_ready"})
    return {
        "clean": str(clean_path),
        "null_spike": str(null_spike_path),
        "duplicates": str(duplicate_path),
        "schema_drift": str(schema_drift_path),
    }