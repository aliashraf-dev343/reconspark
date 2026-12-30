"""Compares full and incremental Gold runs after a new batch.

The input is a data directory with two ingested batches, for example:

    python -m reconspark generate --rows 100000 --data-dir data/source_100k
    python -m reconspark ingest --data-dir data/source_100k
    python benchmarks/benchmark_gold.py --input data/source_100k
"""

import shutil
from datetime import UTC, datetime
from itertools import count

from common import ROOT, create_session, measure, parse_arguments, save_results

from reconspark.pipelines.gold import GOLD_CONTRACTS, build_gold, read_gold
from reconspark.pipelines.silver import build_silver
from reconspark.reconciliation.schemas import RUN_COLUMNS
from reconspark.utils.configuration import load_reconciliation_rules

FIRST_DAY = datetime(2026, 1, 10, tzinfo=UTC)
SECOND_DAY = datetime(2026, 1, 11, tzinfo=UTC)


def main() -> None:
    arguments = parse_arguments(__doc__)
    rules = load_reconciliation_rules(ROOT / "configs" / "reconciliation_rules.yaml")
    work = arguments.input / "bench"
    shutil.rmtree(work, ignore_errors=True)
    silver, gold = work / "silver", work / "gold"
    spark, settings, _ = create_session("benchmark-gold")
    try:
        bronze = arguments.input / "bronze"
        build_silver(spark, bronze, silver, rules, "first", ["batch_001"])
        build_gold(spark, silver, gold, rules, "first", FIRST_DAY)
        build_silver(spark, bronze, silver, rules, "second")
        numbers = count()

        def build(incremental: bool):
            # The published run stays the same, so every repetition starts from the same state.
            return build_gold(
                spark,
                silver,
                gold,
                rules,
                f"run_{next(numbers)}",
                SECOND_DAY,
                incremental=incremental,
                publish=False,
            )

        results, snapshots = {}, {}
        for mode in ("full", "incremental"):
            results[mode], snapshots[mode] = measure(lambda mode=mode: build(mode == "incremental"))
        for name in GOLD_CONTRACTS:
            full, incremental = (
                read_gold(spark, gold, name, snapshot.run_id).drop(*RUN_COLUMNS)
                for snapshot in snapshots.values()
            )
            if full.exceptAll(incremental).count() or incremental.exceptAll(full).count():
                raise RuntimeError(f"Different results in {name}")
        results["recalculated"] = snapshots["incremental"].counts["recalculated"]
        results["rows"] = {
            name: sum(snapshots["full"].counts[name].values())
            for name in ("order_reconciliation", "settlement_reconciliation")
        }
    finally:
        spark.stop()
        shutil.rmtree(work, ignore_errors=True)
    save_results("full_vs_incremental", settings, results)


if __name__ == "__main__":
    main()
