"""Benchmark the SQL fixtures in one local Spark session."""

import argparse
import csv
import json
import os
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter_ns

SQL = Path(__file__).resolve().parents[1] / "queries" / "tpch"
QUERIES = ("q1", "q3", "q5", "q6", "q10", "q12", "q14")
TABLES = ("customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier")
WIDTH = 8


def matches(query, column, value, expected):
    if value is None or expected is None:
        return value is expected
    # These are doubles in DuckDB and fixed-scale decimals in Spark.
    if (query == "q1" and column in ("avg_qty", "avg_price", "avg_disc")) or (
        query == "q14" and column == "promo_revenue"
    ):
        return isinstance(value, Decimal) and value == Decimal(expected).quantize(
            Decimal("0.000001"), rounding=ROUND_HALF_UP
        )
    if isinstance(value, Decimal):
        return value == Decimal(expected)
    return str(value) == expected


def verify(query, columns, rows, answer):
    if columns != answer["columns"]:
        raise ValueError(f"{query} columns {columns} differ from {answer['columns']}")
    if len(rows) != len(answer["rows"]):
        raise ValueError(f"{query} got {len(rows)} rows, expected {len(answer['rows'])}")
    for i, (row, want) in enumerate(zip(rows, answer["rows"]), 1):
        for column, value, expected in zip(columns, row, want, strict=True):
            if not matches(query, column, value, expected):
                raise ValueError(f"{query} row {i} {column} got {value!r}, expected {expected!r}")


def measure(spark, answers, output):
    with output.open("w", newline="") as f:
        writer = csv.writer(f, lineterminator="\n")
        writer.writerow(["engine", "parallelism", "query", "sample", "elapsed_ns", "rows"])
        for query in QUERIES:
            answer = answers[query]
            sql = (SQL / f"{query}.sql").read_text()
            if sql != answer["sql"] or not answer["rows"]:
                raise ValueError(f"missing or stale DuckDB result for {query}")
            for sample in range(4):
                start = perf_counter_ns()
                frame = spark.sql(sql)
                rows = frame.collect()
                elapsed = perf_counter_ns() - start
                verify(query, frame.columns, rows, answer)
                writer.writerow(["spark", WIDTH, query, sample, elapsed, len(rows)])
                f.flush()
            print(f"Spark {query} verified one warmup and three measured runs", flush=True)


def main():
    from pyspark.sql import SparkSession

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("parquet_dir", type=Path)
    parser.add_argument("answers_json", type=Path)
    parser.add_argument("output_csv", type=Path)
    args = parser.parse_args()
    answers = json.loads(args.answers_json.read_text())
    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
    with TemporaryDirectory(prefix="queryfleet-spark-") as tmp:
        os.environ["SPARK_LOCAL_DIRS"] = tmp
        builder = (
            SparkSession.builder.master(f"local[{WIDTH}]")
            .appName("QueryFleet TPC-H")
            .config("spark.driver.host", "127.0.0.1")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.driver.memory", "8g")
            .config("spark.sql.shuffle.partitions", WIDTH)
            .config("spark.sql.adaptive.enabled", "true")
            .config("spark.sql.warehouse.dir", (Path(tmp) / "warehouse").as_uri())
            .config("spark.ui.enabled", "false")
            .config("spark.ui.showConsoleProgress", "false")
        )
        with builder.getOrCreate() as spark:
            sc = spark.sparkContext
            java = sc._jvm.java.lang.System
            metadata = {
                "spark_version": spark.version,
                "java_version": java.getProperty("java.version"),
                "java_vendor": java.getProperty("java.vendor"),
                "master": sc.master,
                "driver_memory": sc.getConf().get("spark.driver.memory"),
                "shuffle_partitions": int(spark.conf.get("spark.sql.shuffle.partitions")),
                "adaptive_execution": spark.conf.get("spark.sql.adaptive.enabled") == "true",
            }
            args.output_csv.with_suffix(".json").write_text(json.dumps(metadata, indent=2) + "\n")
            for table in TABLES:
                files = sorted((args.parquet_dir / table).glob("*.parquet"))
                if not files:
                    raise ValueError(f"no Parquet files for {table}")
                spark.read.parquet(*map(str, files)).createOrReplaceTempView(table)
            measure(spark, answers, args.output_csv)


if __name__ == "__main__":
    main()
