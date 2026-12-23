from pathlib import Path

from dataops_ai.storage.duckdb_sandbox import DuckDBSandbox
from dataops_ai.storage.quality_validator import DeterministicQualityValidator
from dataops_ai.storage.sample_datasets import generate_sample_datasets


EXPECTED_COLUMNS = [
    "order_id",
    "customer_id",
    "amount",
    "currency",
    "order_date",
]


def _validator_for_dataset(
    dataset_path: str,
    tmp_path: Path,
    table_name: str,
) -> DeterministicQualityValidator:
    sandbox = DuckDBSandbox(db_path=tmp_path / f"{table_name}.duckdb")
    sandbox.load_file_to_table(dataset_path, table_name)
    return DeterministicQualityValidator(sandbox)


def test_clean_dataset_passes_pandera_validation(tmp_path: Path) -> None:
    datasets = generate_sample_datasets(raw_dir=tmp_path / "raw")

    validator = _validator_for_dataset(
        datasets["clean"], tmp_path, "orders_clean"
    )

    evidence = validator.validate_table(
        "INC-PANDERA-CLEAN",
        "orders_clean",
        EXPECTED_COLUMNS,
    )

    assert evidence.structured_payload["passed"] is True
    assert evidence.structured_payload["pandera"]["passed"] is True
    assert evidence.structured_payload["pandera"]["error_count"] == 0


def test_pandera_rejects_invalid_type_and_extra_column(
    tmp_path: Path,
) -> None:
    datasets = generate_sample_datasets(raw_dir=tmp_path / "raw")

    validator = _validator_for_dataset(
        datasets["schema_drift"], tmp_path, "orders_bad_schema"
    )

    evidence = validator.validate_table(
        "INC-PANDERA-DRIFT",
        "orders_bad_schema",
        EXPECTED_COLUMNS,
    )

    payload = evidence.structured_payload

    assert payload["passed"] is False
    assert payload["pandera"]["passed"] is False
    assert payload["pandera"]["error_count"] > 0
    assert payload["extra_columns"] == ["promo_tag"]


def test_pandera_rejects_missing_expected_column(
    tmp_path: Path,
) -> None:
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir(parents=True)

    dataset_path = raw_dir / "orders_missing_currency.csv"
    dataset_path.write_text(
        "order_id,customer_id,amount,order_date\n"
        "ORD-5001,CUST-01,120.50,2026-12-11\n",
        encoding="utf-8",
    )

    validator = _validator_for_dataset(
        str(dataset_path), tmp_path, "orders_missing_column"
    )

    evidence = validator.validate_table(
        "INC-PANDERA-MISSING",
        "orders_missing_column",
        EXPECTED_COLUMNS,
    )

    payload = evidence.structured_payload

    assert payload["passed"] is False
    assert payload["missing_columns"] == ["currency"]
    assert payload["pandera"]["passed"] is False


def test_duckdb_null_threshold_remains_independent_of_pandera(
    tmp_path: Path,
) -> None:
    datasets = generate_sample_datasets(raw_dir=tmp_path / "raw")

    validator = _validator_for_dataset(
        datasets["null_spike"], tmp_path, "orders_null_spike"
    )

    evidence = validator.validate_table(
        "INC-PANDERA-NULL",
        "orders_null_spike",
        EXPECTED_COLUMNS,
    )

    payload = evidence.structured_payload

    # Nullability of non-key fields is allowed by the Pandera schema.
    assert payload["pandera"]["passed"] is True

    # The existing DuckDB null-ratio rule independently rejects the spike.
    assert payload["duckdb_passed"] is False
    assert payload["passed"] is False
    assert "amount" in payload["high_null_columns"]


def test_pandera_rejects_duplicate_primary_key(
    tmp_path: Path,
) -> None:
    datasets = generate_sample_datasets(raw_dir=tmp_path / "raw")

    validator = _validator_for_dataset(
        datasets["duplicates"], tmp_path, "orders_duplicate_key"
    )

    evidence = validator.validate_table(
        "INC-PANDERA-DUPLICATES",
        "orders_duplicate_key",
        EXPECTED_COLUMNS,
    )

    payload = evidence.structured_payload

    assert payload["duplicate_rows"] == 1
    assert payload["pandera"]["passed"] is False
    assert payload["passed"] is False