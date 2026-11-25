#!/usr/bin/env python3
"""
Compare:
  1) Spark-native PySpark: spark.read.text + SQL substring + casts
  2) Custom Scala DataSource: .format("fixedwidth")

The benchmark forces evaluation of every parsed column by calculating a
row count and a checksum over all columns. It does NOT use show() or count()
alone, because those can avoid evaluating projected fields.

Example:
spark-submit \
  --master local[*] \
  --jars /path/to/spark-fixedwidth_2.12-0.1.0.jar \
  benchmark_fixedwidth.py \
  --input ./fixedwidth_test.txt \
  --names contract_id,customer_id,amount,contract_date,status \
  --widths 12,15,14,8,1 \
  --types string,long,decimal(18,2),date,string \
  --encoding ISO-8859-1 \
  --date-format yyyyMMdd \
  --warmups 1 --runs 3

If your Scala provider uses different option names or a different date format,
edit scala_reader() below to match its actual API. The known option names here
are based on the project configuration discussed with the user.
"""

import argparse
import csv
import json
import time
from decimal import Decimal

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    StringType, LongType, IntegerType, DoubleType, FloatType,
    BooleanType, DateType, TimestampType, DecimalType
)


def split_top_level(value):
    """Split comma-separated values, preserving commas inside type(...) e.g. decimal(18,2)."""
    result, current, depth = [], [], 0
    for ch in value:
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        if ch == "," and depth == 0:
            result.append("".join(current).strip())
            current = []
        else:
            current.append(ch)
    if current:
        result.append("".join(current).strip())
    return result


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--input", required=True, help="Input fixed-width text file or directory")
    p.add_argument("--names", required=True, help="Comma-separated column names")
    p.add_argument("--widths", required=True, help="Comma-separated byte/character widths")
    p.add_argument("--types", required=True,
                   help="Comma-separated Spark types; decimal(18,2) is supported")
    p.add_argument("--encoding", default="ISO-8859-1")
    p.add_argument("--date-format", default="yyyyMMdd",
                   help="Spark date pattern used for date columns")
    p.add_argument("--mode", default="PERMISSIVE",
                   choices=["PERMISSIVE", "DROPMALFORMED", "FAILFAST"])
    p.add_argument("--trim", action="store_true",
                   help="Trim extracted fields before casting (must match Scala behavior)")
    p.add_argument("--header", action="store_true",
                   help="Drop the first record in both readers (benchmark convenience only)")
    p.add_argument("--warmups", type=int, default=1)
    p.add_argument("--runs", type=int, default=3)
    p.add_argument("--output-csv", default="fixedwidth_benchmark_results.csv")
    p.add_argument("--app-name", default="fixedwidth-parser-benchmark")
    p.add_argument("--input-split-mb", type=int, default=128,
                   help="Requested Hadoop max input split size; same SparkContext for both")
    return p.parse_args()


def spark_type(type_name):
    t = type_name.strip().lower()
    if t in ("string", "str"):
        return StringType()
    if t in ("long", "bigint"):
        return LongType()
    if t in ("int", "integer"):
        return IntegerType()
    if t in ("double",):
        return DoubleType()
    if t in ("float",):
        return FloatType()
    if t in ("boolean", "bool"):
        return BooleanType()
    if t == "date":
        return DateType()
    if t in ("timestamp", "timestamp_ntz"):
        return TimestampType()
    if t.startswith("decimal(") and t.endswith(")"):
        precision, scale = t[8:-1].split(",")
        return DecimalType(int(precision), int(scale))
    raise ValueError(f"Unsupported benchmark type: {type_name}")


def pyspark_reader(spark, args, names, widths, types):
    # Spark's text source exposes each input line as the "value" column.
    raw = (
        spark.read
        .option("encoding", args.encoding)
        .text(args.input)
    )
    if args.header:
        # Benchmark-only simple header removal. For production, prefer a
        # deterministic source/header strategy rather than collecting a row.
        first_line = raw.select("value").first()["value"]
        raw = raw.filter(F.col("value") != F.lit(first_line))

    expressions = []
    start = 1  # Spark substring positions are 1-based.
    for name, width, type_name in zip(names, widths, types):
        width = int(width)
        field = F.substring(F.col("value"), start, width)
    # for name, width, type_name in zip(names, widths, types):
    #     field = F.substring(F.col("value"), start, width)
        if args.trim:
            field = F.trim(field)
        t = type_name.strip().lower()
        if t == "date":
            field = F.to_date(field, args.date_format)
        elif t in ("timestamp", "timestamp_ntz"):
            field = F.to_timestamp(field, args.date_format)
        else:
            field = field.cast(type_name)
        expressions.append(field.alias(name))
        start += width

    return raw.select(*expressions)


def scala_reader(spark, args, names, widths, types):
    opts = {
        "path": args.input,
        "encoding": args.encoding,
        "fieldNames": ",".join(names),
        "fieldWidths": ",".join(map(str, widths)),
        "fieldTypes": ",".join(types),
        "dateFormat": args.date_format,
        "mode": "FAILFAST",
    }

    return spark.read.format("fixedwidth").options(**opts).load()


def fingerprint(df, names):
    """
    Forces Spark to evaluate every output column. Hash is a benchmark fingerprint,
    not a cryptographic checksum. Decimal sum avoids long-sum overflow.
    """
    row_hash = F.xxhash64(*[F.col(c) for c in names]).cast("decimal(38,0)")
    result = (
        df.agg(
            F.count(F.lit(1)).alias("rows"),
            F.sum(row_hash).alias("checksum")
        )
        .collect()[0]
    )
    return int(result["rows"]), str(result["checksum"] or "0")


def run_once(label, reader, spark, args, names, run_number, phase):
    start = time.perf_counter()
    df = reader(
        spark,
        args,
        names,
        split_top_level(args.widths),
        split_top_level(args.types)
    )
    
    rows, checksum = fingerprint(df, names)
    elapsed = time.perf_counter() - start
    return {
        "parser": label,
        "phase": phase,
        "run": run_number,
        "seconds": round(elapsed, 3),
        "rows": rows,
        "rows_per_second": round(rows / elapsed, 2) if elapsed else None,
        "checksum": checksum,
    }


def main():
    args = parse_args()
    names = split_top_level(args.names)
    widths = [int(x) for x in split_top_level(args.widths)]
    types = split_top_level(args.types)

    if not (len(names) == len(widths) == len(types)):
        raise SystemExit(
            f"Configuration mismatch: names={len(names)}, "
            f"widths={len(widths)}, types={len(types)}"
        )
    if args.runs < 1 or args.warmups < 0:
        raise SystemExit("--runs must be >= 1 and --warmups must be >= 0")

    spark = (
        SparkSession.builder
        .appName(args.app_name)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # Apply a common split-size request to Hadoop readers. Actual split behavior
    # still depends on the input format and filesystem implementation.
    split_bytes = args.input_split_mb * 1024 * 1024
    hconf = spark.sparkContext._jsc.hadoopConfiguration()
    hconf.setLong("mapreduce.input.fileinputformat.split.maxsize", split_bytes)

    readers = [
        ("pyspark_native", pyspark_reader),
        ("scala_datasource", scala_reader),
    ]

    results = []
    print("\n=== Warm-up runs (not included in averages) ===")
    for i in range(1, args.warmups + 1):
        for label, reader in readers:
            try:
                r = run_once(label, reader, spark, args, names, i, "warmup")
                print(json.dumps(r))
            except Exception as exc:
                print(f"FAILED {label} warmup {i}: {type(exc).__name__}: {exc}")
                raise

    print("\n=== Measured runs ===")
    # Alternate order to reduce systematic first-reader / filesystem-cache bias.
    for i in range(1, args.runs + 1):
        order = readers if i % 2 else list(reversed(readers))
        for label, reader in order:
            r = run_once(label, reader, spark, args, names, i, "measured")
            results.append(r)
            print(json.dumps(r))

    # Validate equivalent row counts and fingerprints.
    by_parser = {}
    for r in results:
        by_parser.setdefault(r["parser"], []).append(r)

    if len(by_parser) == 2:
        p_runs = by_parser["pyspark_native"]
        s_runs = by_parser["scala_datasource"]
        p_fp = {(r["rows"], r["checksum"]) for r in p_runs}
        s_fp = {(r["rows"], r["checksum"]) for r in s_runs}
        print("\n=== Correctness comparison ===")
        print(f"PySpark fingerprints: {p_fp}")
        print(f"Scala fingerprints:   {s_fp}")
        print(f"Equivalent output:    {p_fp == s_fp}")
        if p_fp != s_fp:
            print("WARNING: Do not compare speed until parsing semantics match.")

    print("\n=== Timing summary ===")
    summary = {}
    for label, runs in by_parser.items():
        times = sorted(r["seconds"] for r in runs)
        avg = sum(times) / len(times)
        median = times[len(times) // 2]
        summary[label] = {"average_seconds": round(avg, 3),
                          "median_seconds": round(median, 3)}
        print(f"{label}: average={avg:.3f}s, median={median:.3f}s")

    if len(summary) == 2:
        p = summary["pyspark_native"]["median_seconds"]
        s = summary["scala_datasource"]["median_seconds"]
        if p > 0 and s > 0:
            faster = "Scala DataSource" if s < p else "PySpark native"
            ratio = max(p, s) / min(p, s)
            print(f"\nMedian winner: {faster} ({ratio:.2f}x relative speed)")

    with open(args.output_csv, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=["parser", "phase", "run", "seconds",
                        "rows", "rows_per_second", "checksum"]
        )
        writer.writeheader()
        writer.writerows(results)
    print(f"\nResults written to: {args.output_csv}")
    spark.stop()


if __name__ == "__main__":
    main()
