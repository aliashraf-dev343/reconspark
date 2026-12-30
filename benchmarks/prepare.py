"""Derives benchmark inputs of several sizes from a published Silver run.

Usage:
    python -m reconspark generate --rows 1000000 --batches 1 --data-dir data/source_1m
    python -m reconspark ingest --data-dir data/source_1m
    python -m reconspark silver --data-dir data/source_1m
    python benchmarks/prepare.py --source data/source_1m
"""

import argparse
from pathlib import Path

from common import ROOT, create_session
from pyspark.sql import functions as F  # noqa: N812

from reconspark.pipelines.silver import read_silver

SIZES = (1_000, 100_000, 1_000_000)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--output", type=Path, default=ROOT / "data" / "benchmark")
    arguments = parser.parse_args()
    spark, _, _ = create_session("benchmark-prepare")
    try:
        for size in SIZES:
            for dataset in ("orders", "payments"):
                # Generated order identifiers contain the order number.
                number = F.substring("order_id", 5, 9).cast("int")
                records = read_silver(spark, arguments.source / "silver", dataset)
                target = arguments.output / str(size) / dataset
                records.where(number <= size).coalesce(4).write.parquet(str(target))
                print(target, spark.read.parquet(str(target)).count())
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
