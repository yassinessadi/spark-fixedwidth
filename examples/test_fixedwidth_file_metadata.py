#!/usr/bin/env python3
"""
Generate a fixed-width file with a file-metadata header, then read it twice:
  1) output=DATA     -> business rows only
  2) output=METADATA -> one metadata row per file

Example:
spark-submit \
  --jars target/scala-2.12/spark-fixedwidth_2.12-0.1.0.jar \
  examples/test_fixedwidth_file_metadata.py \
  --input /tmp/fixedwidth_metadata_test.txt \
  --rows 10000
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
DATA_WIDTHS = [c[1] for c in COLUMNS]
DATA_LENGTH = sum(DATA_WIDTHS)

# File header layout: record_count(10), file_name(40), description(50), business_date(8)
META_FIELDS = [
    ("record_count", 10, "long"),
    ("file_name", 40, "string"),
    ("description", 50, "string"),
    ("business_date", 8, "date"),
]
META_WIDTHS = [f[1] for f in META_FIELDS]


def fit(value, width, align="left"):
    raw = str(value).encode("ISO-8859-1")
    if len(raw) > width:
        raise ValueError(f"{value!r} is {len(raw)} bytes; width is {width}")
    pad = b" " * (width - len(raw))
    return pad + raw if align == "right" else raw + pad


def format_data(values):
    chunks = []
    for (_, width, typ), value in zip(COLUMNS, values):
        right = typ in ("long", "int") or typ.startswith("decimal")
        chunks.append(fit(value, width, "right" if right else "left"))
    record = b"".join(chunks)
    assert len(record) == DATA_LENGTH
    return record


def make_data_row(i):
    start = date(2024, 1, 1) + timedelta(days=i % 730)
    end = start + timedelta(days=365)
    values = [
        f"CTR{i:08d}",
        100000000000000 + i,
        f"{Decimal('1250.50') + Decimal(i % 1000):.2f}",
        start.strftime("%Y%m%d"),
        "A" if i % 5 else "I",
        100 + (i % 900),
        "MAD" if i % 2 == 0 else "EUR",
        f"PROD{i % 1000:08d}",
        f"ACCT{i:012d}",
        f"{Decimal('25000.75') + Decimal(i % 5000):.2f}",
        f"{Decimal('3.25') + Decimal(i % 100) / Decimal('100'):.2f}",
        12 + (i % 49),
        f"{Decimal('150.00') + Decimal(i % 300):.2f}",
        start.strftime("%Y%m%d"),
        end.strftime("%Y%m%d"),
        "MA",
        "WB" if i % 2 == 0 else "BR",
        i % 100,
        "Y" if i % 3 else "N",
        f"REF-{i:012d}",
    ]
    return format_data(values)


def make_metadata_header(row_count, file_name):
    values = [
        row_count,
        file_name,
        "DAILY CONTRACTS EXTRACT",
        "20261126",
    ]
    header = b"".join(
        fit(value, width, "right" if typ == "long" else "left")
        for (_, width, typ), value in zip(META_FIELDS, values)
    )
    assert len(header) == sum(META_WIDTHS)
    return header


def generate_file(path, rows):
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    file_name = os.path.basename(path)
    with open(path, "wb") as out:
        out.write(make_metadata_header(rows, file_name))
        out.write(b"\n")
        for i in range(rows):
            out.write(make_data_row(i))
            out.write(b"\n")
    print(f"Generated {path}")
    print(f"Header bytes: {sum(META_WIDTHS)}")
    print(f"Data record bytes: {DATA_LENGTH}")
    print(f"Data rows: {rows:,}")


def build_data_schema():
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
        StructField(name, type_map[typ], nullable=True)
        for name, _, typ in COLUMNS
    ])


def common_reader(spark, path, data_schema):
    return (
        spark.read.format("fixedwidth")
        .schema(data_schema)
        .option("encoding", "ISO-8859-1")
        .option("fieldWidths", ",".join(map(str, DATA_WIDTHS)))
        .option("dateFormat", "yyyyMMdd")
        .option("mode", "FAILFAST")
        .option("trim", "true")
        .option("headerMode", "METADATA")
        .option("metadataFieldNames", "record_count,file_name,description,business_date")
        .option("metadataFieldTypes", "long,string,string,date")
        .option("metadataFieldWidths", ",".join(map(str, META_WIDTHS)))
        .option("output", "DATA")
        .load(path)
    )


def read_both(spark, path, expected_rows):
    data_schema = build_data_schema()

    # Read 1: only business records. Header is skipped.
    data_df = common_reader(spark, path, data_schema)

    # Read 2: one row per file, with the header metadata only.
    metadata_df = (
        spark.read.format("fixedwidth")
        .schema(data_schema)  # used to validate the data layout options
        .option("encoding", "ISO-8859-1")
        .option("fieldWidths", ",".join(map(str, DATA_WIDTHS)))
        .option("dateFormat", "yyyyMMdd")
        .option("headerMode", "METADATA")
        .option("metadataFieldNames", "record_count,file_name,description,business_date")
        .option("metadataFieldTypes", "long,string,string,date")
        .option("metadataFieldWidths", ",".join(map(str, META_WIDTHS)))
        .option("output", "METADATA")
        .load(path)
    )

    print("\n=== BUSINESS DATA SCHEMA ===")
    data_df.printSchema()
    data_df.show(5, truncate=False)

    actual_rows = data_df.count()
    print(f"Expected rows: {expected_rows:,}; actual rows: {actual_rows:,}")
    if actual_rows != expected_rows:
        raise AssertionError(f"Expected {expected_rows} data rows, got {actual_rows}")

    print("\n=== FILE METADATA SCHEMA ===")
    metadata_df.printSchema()
    metadata_df.show(100, truncate=False)

    metadata_count = metadata_df.count()
    print(f"Metadata rows (one per file): {metadata_count}")
    if metadata_count != 1:
        raise AssertionError(f"Expected one metadata row for this one-file test, got {metadata_count}")

    actual_header_count = metadata_df.select("record_count").first()["record_count"]
    if actual_header_count != expected_rows:
        raise AssertionError(
            f"Header record_count={actual_header_count}, expected {expected_rows}"
        )

    print("\nPASS: business data and file metadata are returned separately.")



def main():
    parser = argparse.ArgumentParser(
        description="Generate and test the FixedWidth DataSource"
    )

    parser.add_argument(
        "--input",
        default="/tmp/fixedwidth_metadata_test.txt"
    )

    parser.add_argument(
        "--rows",
        type=int,
        default=10000
    )

    parser.add_argument(
        "--generate-only",
        action="store_true",
        help="Generate the file only, without starting Spark"
    )

    parser.add_argument(
        "--regenerate",
        action="store_true",
        help="Regenerate the file before running Spark tests"
    )

    args = parser.parse_args()

    if args.rows < 1:
        parser.error("--rows must be >= 1")

    # Mode 1: Generate file and exit.
    if args.generate_only:
        generate_file(args.input, args.rows)
        return

    # Mode 2: Regenerate file, then run tests.
    if args.regenerate:
        generate_file(args.input, args.rows)

    # Mode 3: Read an existing file.
    if not os.path.isfile(args.input):
        raise FileNotFoundError(
            f"Input file does not exist: {args.input}\n"
            "Generate it first using --generate-only."
        )

    file_size = os.path.getsize(args.input)

    print("\n=== INPUT FILE ===")
    print(f"Path: {args.input}")
    print(f"Size: {file_size:,} bytes")
    print(f"Size: {file_size / (1024 ** 3):.3f} GiB")
    print(f"Expected business rows: {args.rows:,}")

    spark = (
        SparkSession.builder
        .appName("FixedWidthFileMetadataTest")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        read_both(spark, args.input, args.rows)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()