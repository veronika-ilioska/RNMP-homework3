import argparse
from pathlib import Path

import pandas as pd
from sklearn.model_selection import train_test_split

RECORD_ID = "record_id"
TARGET = "Diabetes_binary"
SOURCE_NAME = "diabetes_binary_health_indicators_BRFSS2015.csv"
DEFAULT_OUTPUT = Path(__file__).resolve().parent / "data"


def main() -> None:
    parser = argparse.ArgumentParser(description="Split the BRFSS 2015 binary diabetes dataset 80/20.")
    parser.add_argument(
        "source",
        type=Path,
        nargs="?",
        help="Path to the source CSV or downloaded directory. Defaults to the source CSV in data/, or KaggleHub.",
    )
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT, help="Directory for both output CSVs.")
    args = parser.parse_args()

    source = args.source or DEFAULT_OUTPUT / SOURCE_NAME
    if args.source is None and not source.is_file():
        import kagglehub

        source = Path(kagglehub.dataset_download("alexteboul/diabetes-health-indicators-dataset"))
    if source.is_dir():
        source /= SOURCE_NAME
    if not source.is_file():
        parser.error(f"Source CSV not found: {source}")

    dataset = pd.read_csv(source)
    if TARGET not in dataset.columns:
        parser.error(f"Expected column {TARGET!r} in {source}")

    # Assign a stable ID from the original row order before splitting.
    if RECORD_ID in dataset.columns:
        record_ids = dataset.pop(RECORD_ID)
        if not pd.api.types.is_integer_dtype(record_ids) or not record_ids.is_unique or (record_ids < 1).any():
            parser.error(f"Expected unique positive integer IDs in {RECORD_ID!r}")
    else:
        record_ids = range(1, len(dataset) + 1)
    dataset.insert(0, RECORD_ID, record_ids)

    offline, online = train_test_split(
        dataset,
        test_size=0.20,
        random_state=42,
        stratify=dataset[TARGET],
    )

    args.output_dir.mkdir(parents=True, exist_ok=True)
    for name, split in (("offline", offline), ("online", online)):
        output_file = args.output_dir / f"{name}.csv"
        split.to_csv(output_file, index=False)
        proportions = split[TARGET].value_counts(normalize=True).sort_index()
        distribution = ", ".join(f"{label:g}={share:.2%}" for label, share in proportions.items())
        print(f"{output_file}: {len(split):,} rows ({distribution})")


if __name__ == "__main__":
    main()
