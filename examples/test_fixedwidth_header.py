#!/usr/bin/env python3
"""
Generate a fixed-width test file with one header line, then read it with the
custom Spark DataSource: com.example.spark.fixedwidth.FixedWidthProvider.

Example:
  spark-submit \
    --class ...  # not needed: this is a PySpark script
    test_fixedwidth_header.py \
    --input /tmp/fixedwidth_header_test.txt \
    --rows 10000 \
    --mode test

Run with:
  spark-submit --jars target/scala-2.12/spark-fixedwidth_2.12-0.1.0.jar \
      test_fixedwidth_header.py --input /tmp/fixedwidth_header_test.txt --rows 10000

IMPORTANT:
- This test assumes the Scala DataSource implements .option("headerMode", "SKIP").
- The header is a fixed-width label row and is skipped; it is NOT included in the
  returned DataFrame.
- Widths are byte widths. ISO-8859-1 is used so each generated character is one byte.
"""

import argparse
import os
from datetime import date, timedelta
from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType, DecimalType,
    DateType, IntegerType
)

COLUMNS = [
    ("contract_id", 12, "string"),
    ("customer_id", 15, "long"),
    ("amount", 14, "decimal(18,2)"),
    ("contract_date", 8, "date"),
    ("status", 1, "string"),
    ("branch_id", 5, "int"),
    ("currency", 3, "string"),
    ("product_code", 12, "string"),
    ("account_no", 16, "string"),
    ("balance", 16, "decimal(18,2)"),
    ("rate", 7, "decimal(7,2)"),
    ("term_months", 3, "int"),
    ("installment", 12, "decimal(12,2)"),
    ("start_date", 8, "date"),
    ("end_date", 8, "date"),
    ("country", 2, "string"),
    ("channel", 2, "string"),
    ("risk_score", 3, "int"),
    ("active_flag", 1, "string"),
    ("reference", 20, "string"),
]

FIELD_NAMES = [c[0] for c in COLUMNS]
FIELD_WIDTHS = [c[1] for c in COLUMNS]
FIELD_TYPES = [c[2] for c in COLUMNS]
EXPECTED_RECORD_LENGTH = sum(FIELD_WIDTHS)


def fit(value, width, align="left"):
    """Convert a value to a fixed-width ISO-8859-1 field."""
    value = str(value)
    encoded = value.encode("ISO-8859-1")
    if len(encoded) > width:
        raise ValueError(
            f"Value {value!r} is {len(encoded)} bytes; field width is {width}"
        )
    padding = width - len(encoded)
    if align == "right":
        return (b" " * padding) + encoded
    return encoded + (b" " * padding)


def format_record(values):
    """Build one record according to the COLUMNS layout."""
    chunks = []
    for (name, width, spark_type), value in zip(COLUMNS, values):
        right = spark_type in ("long", "int") or spark_type.startswith("decimal")
        chunks.append(fit(value, width, "right" if right else "left"))
    record = b"".join(chunks)
    if len(record) != EXPECTED_RECORD_LENGTH:
        raise AssertionError(
            f"Generated record has {len(record)} bytes; expected {EXPECTED_RECORD_LENGTH}"
        )
    return record


def make_header():
    # Header labels are descriptive only and are skipped by the reader.
    # Some column names are longer than their physical field widths
    # (for example, "contract_date" in an 8-byte date field), so truncate
    # each label to its field width before padding.
    chunks = []
    for name, width in zip(FIELD_NAMES, FIELD_WIDTHS):
        label = name.encode("ISO-8859-1")[:width]
        chunks.append(label + (b" " * (width - len(label))))

    header = b"".join(chunks)
    if len(header) != EXPECTED_RECORD_LENGTH:
        raise AssertionError(
            f"Generated header has {len(header)} bytes; "
            f"expected {EXPECTED_RECORD_LENGTH}"
        )
    return header


def make_data_row(i):
    base_date = date(2024, 1, 1) + timedelta(days=i % 730)
    end_date = base_date + timedelta(days=365)
    values = [
        f"CTR{i:08d}",                 # contract_id: 12
        100000000000000 + i,           # customer_id: long
        f"{Decimal('1250.50') + Decimal(i % 1000):.2f}",
        base_date.strftime("%Y%m%d"),
        "A" if i % 5 else "I",
        100 + (i % 900),
        "MAD" if i % 2 == 0 else "EUR",
        f"PROD{i % 1000:08d}",
        f"ACCT{i:012d}",
        f"{Decimal('25000.75') + Decimal(i % 5000):.2f}",
        f"{Decimal('3.25') + Decimal(i % 100) / Decimal('100'):.2f}",
        12 + (i % 49),
        f"{Decimal('150.00') + Decimal(i % 300):.2f}",
        base_date.strftime("%Y%m%d"),
        end_date.strftime("%Y%m%d"),
        "MA",
        "WB" if i % 2 == 0 else "BR",
        i % 100,
        "Y" if i % 3 else "N",
        f"REF-{i:012d}",
    ]
    return format_record(values)


def generate_file(path, rows):
    parent = os.path.dirname(os.path.abspath(path))
    os.makedirs(parent, exist_ok=True)

    with open(path, "wb") as output:
        output.write(make_header())
        output.write(b"\n")
        for i in range(rows):
            output.write(make_data_row(i))
            output.write(b"\n")

    print(f"Generated: {path}")
    print(f"Data rows: {rows:,}")
    print(f"Header + data record width: {EXPECTED_RECORD_LENGTH} bytes")
    print(f"Field widths: {','.join(map(str, FIELD_WIDTHS))}")


def build_schema():
    type_map = {
        "string": StringType(),
        "long": LongType(),
        "int": IntegerType(),
        "date": DateType(),
        "decimal(18,2)": DecimalType(18, 2),
        "decimal(7,2)": DecimalType(7, 2),
        "decimal(12,2)": DecimalType(12, 2),
    }
    return StructType([
        StructField(name, type_map[type_name], nullable=True)
        for name, _, type_name in COLUMNS
    ])


def read_with_spark(path, expected_rows):
    spark = (
        SparkSession.builder
        .appName("FixedWidthHeaderReaderTest")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    schema = build_schema()

    df = (
        spark.read
        .format("fixedwidth")
        .schema(schema)
        .option("encoding", "ISO-8859-1")
        .option("fieldWidths", ",".join(map(str, FIELD_WIDTHS)))
        .option("dateFormat", "yyyyMMdd")
        .option("mode", "FAILFAST")
        .option("trim", "true")
        # Requires header support in FixedWidthOptions / FixedWidthRelation.
        .option("headerMode", "SKIP")
        .load(path)
    )

    print("\n=== Schema ===")
    df.printSchema()

    print("\n=== Sample rows ===")
    df.show(10, truncate=False)

    actual_rows = df.count()
    print(f"\nExpected data rows: {expected_rows:,}")
    print(f"Actual data rows:   {actual_rows:,}")

    # A simple correctness aggregate that forces the reader to parse values.
    df.selectExpr(
        "count(*) AS row_count",
        "sum(customer_id) AS customer_id_sum",
        "sum(amount) AS amount_sum",
        "sum(balance) AS balance_sum",
    ).show(truncate=False)

    if actual_rows != expected_rows:
        raise AssertionError(
            f"Row count mismatch: expected {expected_rows}, got {actual_rows}. "
            "Check that headerMode=SKIP is implemented by the Scala DataSource."
        )

    print("\nPASS: fixed-width file was read and the header was skipped.")
    spark.stop()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--input",
        default="/tmp/fixedwidth_header_test.txt",
        help="Local path or Hadoop-compatible path for the generated file",
    )
    parser.add_argument("--rows", type=int, default=10000)
    parser.add_argument(
        "--generate-only",
        action="store_true",
        help="Only generate the test file; do not start Spark",
    )
    args = parser.parse_args()

    if args.rows < 1:
        parser.error("--rows must be >= 1")

    # The generator writes to the local filesystem. For an HDFS destination,
    # generate locally first, then use hdfs dfs -put to upload the file.
    generate_file(args.input, args.rows)

    if not args.generate_only:
        read_with_spark(args.input, args.rows)


if __name__ == "__main__":
    main()
