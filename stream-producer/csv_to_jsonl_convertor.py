import argparse
import csv
import json
from pathlib import Path


DEFAULT_INPUT = (
    Path(__file__).resolve().parent.parent
    / "sample_data"
    / "2020-Apr-sample-25000.csv"
)
DEFAULT_OUTPUT = DEFAULT_INPUT.with_suffix(".jsonl")


def convert_csv_to_jsonl(input_path: Path, output_path: Path) -> int:
    converted_rows = 0

    with input_path.open("r", encoding="utf-8-sig", newline="") as csv_file:
        reader = csv.DictReader(csv_file)
        if reader.fieldnames is None:
            raise ValueError(f"CSV file has no header: {input_path}")
        if len(reader.fieldnames) != len(set(reader.fieldnames)):
            raise ValueError(f"CSV file has duplicate column names: {input_path}")

        with output_path.open("w", encoding="utf-8", newline="\n") as jsonl_file:
            for row_number, row in enumerate(reader, start=2):
                if None in row or any(value is None for value in row.values()):
                    raise ValueError(
                        f"CSV row {row_number} has a different number of fields "
                        f"than the header: {input_path}"
                    )

                json.dump(row, jsonl_file, ensure_ascii=False)
                jsonl_file.write("\n")
                converted_rows += 1

    return converted_rows


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Convert a CSV file to JSON Lines without changing field values."
    )
    parser.add_argument(
        "input",
        nargs="?",
        type=Path,
        default=DEFAULT_INPUT,
        help=f"CSV input file (default: {DEFAULT_INPUT})",
    )
    parser.add_argument(
        "output",
        nargs="?",
        type=Path,
        default=DEFAULT_OUTPUT,
        help=f"JSONL output file (default: {DEFAULT_OUTPUT})",
    )
    args = parser.parse_args()

    converted_rows = convert_csv_to_jsonl(args.input, args.output)
    print(f"Converted {converted_rows} rows from {args.input} to {args.output}")


if __name__ == "__main__":
    main()