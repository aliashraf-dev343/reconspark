"""Compares CSV with Parquet, and partitioned with unpartitioned Parquet."""

import shutil

from common import (
    StageMetrics,
    create_session,
    directory_size,
    measure,
    parse_arguments,
    run_all_rows,
    save_results,
)
from pyspark.sql import DataFrame
from pyspark.sql import functions as F  # noqa: N812

SIZE = "1000000"


def main() -> None:
    arguments = parse_arguments(__doc__)
    work = arguments.input / "storage"
    shutil.rmtree(work, ignore_errors=True)
    spark, settings, _ = create_session("benchmark-storage")
    metrics = StageMetrics(spark)
    try:
        source = spark.read.parquet(str(arguments.input / SIZE / "payments"))
        source = source.withColumn("payment_date", F.to_date("event_ts"))
        paths = {name: work / name for name in ("csv", "parquet", "partitioned")}
        source.write.option("header", True).csv(str(paths["csv"]))
        source.write.parquet(str(paths["parquet"]))
        source.repartition("payment_date").write.partitionBy("payment_date").parquet(
            str(paths["partitioned"])
        )
        frames = {
            "csv": spark.read.csv(str(paths["csv"]), schema=source.schema, header=True),
            "parquet": spark.read.parquet(str(paths["parquet"])),
            "partitioned": spark.read.parquet(str(paths["partitioned"])),
        }

        def total(records: DataFrame) -> tuple:
            return tuple(records.agg(F.count(F.lit(1)), F.sum("amount_cents")).first())

        one_day = F.col("payment_date") == F.lit("2026-01-05").cast("date")
        three_days = F.col("payment_date").between("2026-01-04", "2026-01-06")
        rare = F.col("amount_cents") > 199_000
        format_queries = {
            "read_all_columns": lambda records: run_all_rows(records),
            "sum_one_column": total,
            "filter_rare_amounts": lambda records: total(records.where(rare)),
        }
        partition_queries = {
            "all_dates": total,
            "one_date": lambda records: total(records.where(one_day)),
            "three_dates": lambda records: total(records.where(three_days)),
        }

        def compare(queries: dict, formats: tuple[str, ...]) -> dict:
            compared = {}
            for query, run in queries.items():
                answers, compared[query] = set(), {}
                for name in formats:
                    timing, answer = measure(lambda run=run, name=name: run(frames[name]))
                    answers.add(answer)
                    observed = metrics.of(lambda run=run, name=name: run(frames[name]))
                    compared[query][name] = timing | {"input_bytes": observed["inputBytes"]}
                if len(answers) != 1:
                    raise RuntimeError(f"Different results for {query}: {answers}")
            return compared

        results = {
            "rows": source.count(),
            "size_bytes": {name: directory_size(path) for name, path in paths.items()},
            "formats": compare(format_queries, ("csv", "parquet")),
            "partitioning": compare(partition_queries, ("parquet", "partitioned")),
        }
    finally:
        spark.stop()
        shutil.rmtree(work, ignore_errors=True)
    save_results("storage", settings, results)


if __name__ == "__main__":
    main()
