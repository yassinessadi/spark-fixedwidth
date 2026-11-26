# Spark FixedWidth

**A Spark DataSource for reading fixed-width files using a simple PySpark API.**

[![Version](https://img.shields.io/badge/version-0.2.0-blue.svg)](https://github.com/yassinessadi/spark-fixedwidth/releases/tag/v0.2.0)
[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.3.x-orange.svg)](https://spark.apache.org/)
[![Scala](https://img.shields.io/badge/Scala-2.12-red.svg)](https://www.scala-lang.org/)
[![Python](https://img.shields.io/badge/PySpark-supported-green.svg)](https://spark.apache.org/docs/latest/api/python/)

Spark FixedWidth is a custom Apache Spark DataSource designed to read fixed-width files efficiently using Spark's distributed processing engine.

It provides a simple API similar to Spark's built-in CSV and Parquet readers:

```python
df = (
    spark.read
    .format("fixedwidth")
    .schema(schema)
    .option("fieldWidths", "12,15,14,8,1")
    .load("/data/input/file.txt")
)
```

The library supports:

- Fixed-width records with configurable field widths.
- Explicit Spark schemas and data type conversion.
- Multiple character encodings.
- Files with or without headers.
- Header skipping.
- File-level metadata extraction.
- Separate business-data and metadata DataFrames.
- Local filesystem and Hadoop-compatible input paths.
- Distributed reading through Spark partitions.

---

# Table of Contents

1. [Overview](#overview)
2. [Architecture](#architecture)
3. [Requirements](#requirements)
4. [Installation](#installation)
5. [Building from Source](#building-from-source)
6. [Quick Start](#quick-start)
7. [Configuration Options](#configuration-options)
8. [Fixed-Width Schema](#fixed-width-schema)
9. [Header Handling](#header-handling)
10. [File Metadata Extraction](#file-metadata-extraction)
11. [Reading Files Without Headers](#reading-files-without-headers)
12. [Reading Files with Simple Headers](#reading-files-with-simple-headers)
13. [Reading Files with Metadata Headers](#reading-files-with-metadata-headers)
14. [Error Handling](#error-handling)
15. [Working with Large Files](#working-with-large-files)
16. [Testing](#testing)
17. [Example Project Structure](#example-project-structure)
18. [Performance Considerations](#performance-considerations)
19. [Limitations and Future Improvements](#limitations-and-future-improvements)
20. [Version History](#version-history)
21. [License](#license)

---

# Overview

Fixed-width files are commonly used in banking, financial services, insurance, mainframe systems, and enterprise data integration.

Unlike CSV files, fixed-width files do not use delimiters to separate columns. Each field occupies a predefined number of characters or bytes.

For example:

```text
CTR000000001000000000000001250.5020240101A
CTR000000011000000000000001251.5020240102A
CTR000000021000000000000001252.5020240103A
```

The structure is defined by field widths:

| Field | Width | Type |
|---|---:|---|
| contract_id | 12 | string |
| customer_id | 15 | long |
| amount | 14 | decimal(18,2) |
| contract_date | 8 | date |
| status | 1 | string |

The parser uses these widths to extract individual fields and convert them into the requested Spark data types.

## Why Spark FixedWidth?

The objective is to make fixed-width ingestion as simple as reading CSV or Parquet while retaining Spark's distributed processing capabilities.

Instead of implementing custom parsing logic in every ingestion pipeline, users can define the file layout once and reuse the DataSource.

---

# Architecture

The library implements a custom Spark DataSource using Scala.

```text
                  PySpark Application
                          |
                          |
                  spark.read.format()
                          |
                          v
                 FixedWidthProvider
                          |
                          v
                 FixedWidthOptions
                          |
                          v
                 FixedWidthRelation
                          |
              +-----------+-----------+
              |                       |
              v                       v
         DATA output             METADATA output
              |                       |
              v                       v
       Hadoop InputFormat          HeaderReader
              |                       |
              v                       v
       Spark Partitions          File Metadata
              |
              v
       FixedWidthParser
              |
              v
       Type Conversion
              |
              v
        Spark DataFrame
```

## Main components

| Component | Responsibility |
|---|---|
| `FixedWidthProvider` | Registers and creates the custom DataSource. |
| `FixedWidthOptions` | Parses and validates reader options. |
| `FixedWidthRelation` | Implements Spark's relation and scan logic. |
| `FixedWidthParser` | Extracts fixed-width fields and converts values. |
| `FixedWidthSchema` | Handles fixed-width schema and type definitions. |
| `FixedWidthTypeParser` | Parses supported type definitions. |
| `HeaderReader` | Reads and parses file-level metadata headers. |
| `FilePathTextInputFormat` | Reads records while preserving file paths and byte offsets. |

The business-data reading path uses Spark RDD partitions. Each partition creates its own parser instance, avoiding the creation of a parser for every record.

---

# Requirements

| Component | Version |
|---|---|
| Apache Spark | 3.3.x |
| Scala | 2.12 |
| PySpark | Compatible with the Spark installation |
| Java | Compatible with your Spark distribution |
| Hadoop | Compatible with the Spark/Hadoop environment |

The library is designed for Spark 3.3.x with Scala 2.12.

Make sure the Scala binary version of the compiled JAR matches your Spark distribution.

---

# Installation

## Option 1: Build from source

Clone the repository:

```bash
git clone https://github.com/yassinessadi/spark-fixedwidth.git

cd spark-fixedwidth
```

Build the library:

```bash
sbt clean package
```

The generated JAR should be available under the project's `target` directory.

The exact output path depends on the configured SBT project and artifact name.

## Option 2: Use the compiled JAR

Pass the compiled JAR to `spark-submit`:

```bash
spark-submit \
    --master local[*] \
    --jars target/scala-2.12/spark-fixedwidth_2.12-0.2.0.jar \
    examples/test_fixedwidth_file_metadata.py
```

Adjust the JAR path to match the actual build output.

## DataSource registration

The library uses Spark's DataSource registration mechanism.

The service registration file is:

```text
src/main/resources/META-INF/services/org.apache.spark.sql.sources.DataSourceRegister
```

Its content:

```text
com.example.spark.fixedwidth.FixedWidthProvider
```

This allows Spark to discover the reader using:

```python
spark.read.format("fixedwidth")
```

---

# Quick Start

The simplest way to read a fixed-width file is to define a Spark schema and provide the field widths.

```python
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    DecimalType,
    DateType
)

spark = (
    SparkSession.builder
    .appName("FixedWidthExample")
    .getOrCreate()
)

schema = StructType([
    StructField("contract_id", StringType(), True),
    StructField("customer_id", LongType(), True),
    StructField("amount", DecimalType(18, 2), True),
    StructField("contract_date", DateType(), True),
    StructField("status", StringType(), True),
])

df = (
    spark.read
    .format("fixedwidth")
    .schema(schema)
    .option("encoding", "ISO-8859-1")
    .option("fieldWidths", "12,15,14,8,1")
    .option("dateFormat", "yyyyMMdd")
    .option("headerMode", "NONE")
    .load("/data/contracts.txt")
)

df.printSchema()
df.show(truncate=False)
```

The resulting DataFrame contains five typed columns.

---

# Configuration Options

The reader accepts configuration through Spark's `.option()` API.

| Option | Description |
|---|---|
| `fieldWidths` | Comma-separated widths of business-data fields. |
| `encoding` | Character encoding used to read the file. |
| `dateFormat` | Date format used to parse date fields. |
| `timestampFormat` | Timestamp format option, subject to parser implementation support. |
| `trim` | Controls trimming of extracted field values. |
| `mode` | Error-handling mode. |
| `headerMode` | Controls how the first line is handled. |
| `output` | Selects business data or file metadata. |
| `metadataFieldNames` | Metadata field names. |
| `metadataFieldTypes` | Metadata field types. |
| `metadataFieldWidths` | Metadata field widths. |

## Output modes

| Value | Description |
|---|---|
| `DATA` | Returns business records. |
| `METADATA` | Returns file-level metadata records. |

Default output is `DATA`.

## Header modes

| Value | Description |
|---|---|
| `NONE` | The file has no header. |
| `SKIP` | Skips the first line. |
| `METADATA` | Parses the first line as file metadata. |

Default header behavior should be checked against the version's configured `FixedWidthOptions`.

---

# Fixed-Width Schema

The schema defines the names and types of business-data columns.

Example:

```python
from pyspark.sql.types import *

schema = StructType([
    StructField("contract_id", StringType(), True),
    StructField("customer_id", LongType(), True),
    StructField("amount", DecimalType(18, 2), True),
    StructField("contract_date", DateType(), True),
    StructField("status", StringType(), True),
    StructField("branch_id", IntegerType(), True),
    StructField("currency", StringType(), True),
])
```

The field widths must follow the same order as the schema.

```python
.option("fieldWidths", "12,15,14,8,1,5,3")
```

For this schema:

| Column | Width |
|---|---:|
| contract_id | 12 |
| customer_id | 15 |
| amount | 14 |
| contract_date | 8 |
| status | 1 |
| branch_id | 5 |
| currency | 3 |

**Important:** The number of field widths must match the number of columns in the business schema.

## Supported types

The parser supports the following types in the current implementation:

- `string`
- `short`
- `int`
- `integer`
- `long`
- `float`
- `double`
- `boolean`
- `date`
- `timestamp`
- `decimal(precision,scale)`

The precise conversion behavior depends on the parser implementation and configured formats.

---

# Header Handling

Many enterprise fixed-width files contain a first line that is not a business record.

For example, a file can contain:

```text
0000010000CONTRACTS_DAILY.TXT              DAILY CONTRACTS EXTRACT                       20261126
CTR000000001000000000000001250.5020240101A
CTR000000011000000000000001251.5020240102A
CTR000000021000000000000001252.5020240103A
```

The first line may contain:

- Expected record count.
- Original filename.
- File description.
- Business date.
- Processing information.

The library supports three header modes.

## 1. NONE

Use this mode when the file does not contain a header.

```python
.option("headerMode", "NONE")
```

Behavior:

- No line is skipped.
- The first line is parsed as a business record.
- Every valid input record is considered business data.

## 2. SKIP

Use this mode when the file contains a header that should simply be ignored.

```python
.option("headerMode", "SKIP")
```

Behavior:

- The first line is skipped.
- The remaining lines are parsed as business records.
- Header content is not extracted.

## 3. METADATA

Use this mode when the first line contains structured file-level metadata.

```python
.option("headerMode", "METADATA")
```

Behavior:

- The first line is read as metadata.
- The first line is excluded from business data.
- Metadata can be retrieved separately using `output=METADATA`.

This is useful for ingestion pipelines that need to validate the record count or extract the business date before processing the business records.

---

# File Metadata Extraction

One of the main features introduced in v0.2.0 is the ability to read file-level metadata separately from business records.

The library provides two independent outputs:

```text
                 Fixed-Width File
                        |
              +---------+---------+
              |                   |
              v                   v
          output=DATA       output=METADATA
              |                   |
              v                   v
        Business Data        File Metadata
```

Metadata is not appended to every business record.

Instead, the library returns one metadata row per physical file.

This avoids repeating the same file-level information across millions of business records.

## Example metadata header

Assume the first line contains:

| Field | Width | Type |
|---|---:|---|
| record_count | 10 | long |
| file_name | 40 | string |
| description | 50 | string |
| business_date | 8 | date |

Configure the metadata layout:

```python
metadata_names = "record_count,file_name,description,business_date"
metadata_types = "long,string,string,date"
metadata_widths = "10,40,50,8"
```

## Read business records

```python
data_df = (
    spark.read.format("fixedwidth")
    .schema(data_schema)
    .option("encoding", "ISO-8859-1")
    .option("fieldWidths", "12,15,14,8,1")
    .option("dateFormat", "yyyyMMdd")
    .option("headerMode", "METADATA")
    .option("metadataFieldNames", metadata_names)
    .option("metadataFieldTypes", metadata_types)
    .option("metadataFieldWidths", metadata_widths)
    .option("output", "DATA")
    .load("/data/contracts.txt")
)
```

The result contains only business records.

## Read file metadata

```python
metadata_df = (
    spark.read.format("fixedwidth")
    .schema(data_schema)
    .option("encoding", "ISO-8859-1")
    .option("fieldWidths", "12,15,14,8,1")
    .option("headerMode", "METADATA")
    .option("metadataFieldNames", metadata_names)
    .option("metadataFieldTypes", metadata_types)
    .option("metadataFieldWidths", metadata_widths)
    .option("output", "METADATA")
    .load("/data/contracts.txt")
)
```

The resulting DataFrame has the metadata schema:

```text
root
 |-- record_count: long
 |-- file_name: string
 |-- description: string
 |-- business_date: date
```

Example:

```text
+------------+----------------------------+-----------------------+-------------+
|record_count|file_name                   |description            |business_date|
+------------+----------------------------+-----------------------+-------------+
|10000       |contracts.txt               |DAILY CONTRACTS EXTRACT|2026-11-26   |
+------------+----------------------------+-----------------------+-------------+
```

For a single input file, the metadata output contains one row.

For multiple input files, it is designed to return one row per discovered file.

---

# Reading Files Without Headers

A file without a header should use `headerMode=NONE`.

```python
df = (
    spark.read.format("fixedwidth")
    .schema(data_schema)
    .option("encoding", "ISO-8859-1")
    .option("fieldWidths", "12,15,14,8,1")
    .option("headerMode", "NONE")
    .option("output", "DATA")
    .load("/data/contracts_without_header.txt")
)
```

No metadata options are required.

**Important:** Do not use `SKIP` for a headerless file. Doing so would discard the first valid business record.

---

# Reading Files with Simple Headers

When a file has a header that should not be processed:

```python
df = (
    spark.read.format("fixedwidth")
    .schema(data_schema)
    .option("encoding", "ISO-8859-1")
    .option("fieldWidths", "12,15,14,8,1")
    .option("headerMode", "SKIP")
    .option("output", "DATA")
    .load("/data/contracts_with_header.txt")
)
```

The first line is ignored.

No metadata schema is needed.

---

# Reading Files with Metadata Headers

When a file has structured metadata:

```python
df = (
    spark.read.format("fixedwidth")
    .schema(data_schema)
    .option("encoding", "ISO-8859-1")
    .option("fieldWidths", "12,15,14,8,1")
    .option("headerMode", "METADATA")
    .option("metadataFieldNames", "record_count,file_name,description,business_date")
    .option("metadataFieldTypes", "long,string,string,date")
    .option("metadataFieldWidths", "10,40,50,8")
    .option("output", "DATA")
    .load("/data/contracts.txt")
)
```

To retrieve the metadata, change:

```python
.option("output", "METADATA")
```

The metadata schema and business schema are independent.

---

# Error Handling

The reader supports configurable parsing modes through the `mode` option.

Examples:

```python
.option("mode", "FAILFAST")
```

```python
.option("mode", "DROPMALFORMED")
```

| Mode | Behavior |
|---|---|
| `FAILFAST` | Fails when a record cannot be parsed. |
| `DROPMALFORMED` | Drops records that fail parsing. |

For production ingestion, `FAILFAST` is useful when every input record must conform to the declared file layout.

`DROPMALFORMED` can be useful when the pipeline explicitly permits malformed records to be discarded.

---

# Working with Large Files

Spark FixedWidth is designed to process large fixed-width files using Spark's distributed execution model.

For large files, the business-data path uses Hadoop input reading and Spark partitions rather than loading the complete file into Python memory.

Example:

```python
df = (
    spark.read.format("fixedwidth")
    .schema(schema)
    .option("encoding", "ISO-8859-1")
    .option("fieldWidths", "12,15,14,8,1")
    .option("headerMode", "METADATA")
    .option("output", "DATA")
    .load("/datalake/landing/contracts/")
)
```

The input path can be a local filesystem path or a Hadoop-compatible path, provided the Spark/Hadoop environment can access it.

## Example Spark configuration

For an initial distributed test:

```bash
spark-submit \
    --master yarn \
    --deploy-mode cluster \
    --executor-memory 4g \
    --executor-cores 4 \
    --num-executors 4 \
    --jars target/scala-2.12/spark-fixedwidth_2.12-0.2.0.jar \
    examples/test_fixedwidth_file_metadata.py
```

Adjust executor settings to match the available cluster resources.

## Large-file testing recommendations

For meaningful performance testing:

1. Generate the test file once.
2. Reuse the same input file across benchmark runs.
3. Avoid collecting the complete DataFrame.
4. Avoid converting the full DataFrame to Pandas.
5. Measure full-scan operations such as `count()`.
6. Monitor executor memory and task failures.
7. Compare results with Spark's built-in parsing alternatives where applicable.

The parser's actual throughput depends on storage, encoding, record width, conversion costs, partition count, and cluster resources.

---

# Testing

The repository includes an example test script:

```text
examples/test_fixedwidth_file_metadata.py
```

The test demonstrates:

- Generating a fixed-width file.
- Writing a metadata header.
- Reading business records.
- Reading metadata separately.
- Validating the business record count.
- Validating the metadata record count.
- Checking the resulting schemas.

## Generate a test file

```bash
python examples/test_fixedwidth_file_metadata.py \
    --input /tmp/fixedwidth_metadata_test.txt \
    --rows 10000 \
    --generate-only
```

The `--generate-only` option generates the file and exits without starting Spark.

## Read an existing file

```bash
spark-submit \
    --jars target/scala-2.12/spark-fixedwidth_2.12-0.2.0.jar \
    examples/test_fixedwidth_file_metadata.py \
    --input /tmp/fixedwidth_metadata_test.txt \
    --rows 10000
```

The script reads the existing file without regenerating it.

## Regenerate and run the tests

```bash
spark-submit \
    --jars target/scala-2.12/spark-fixedwidth_2.12-0.2.0.jar \
    examples/test_fixedwidth_file_metadata.py \
    --input /tmp/fixedwidth_metadata_test.txt \
    --rows 10000 \
    --regenerate
```

## Test header modes

The reader should be tested with these scenarios:

| Scenario | Configuration | Expected behavior |
|---|---|---|
| No header | `NONE` | All lines are business records. |
| Simple header | `SKIP` | First line is ignored. |
| Metadata header | `METADATA` | First line is extracted as metadata. |

## Test large files

For example, to generate a file containing approximately 4 GiB of business data using 168-byte records and newline delimiters:

```bash
python examples/test_fixedwidth_file_metadata.py \
    --input /data/fixedwidth_4gb.txt \
    --rows 25414007 \
    --generate-only
```

Then run Spark separately:

```bash
spark-submit \
    --jars target/scala-2.12/spark-fixedwidth_2.12-0.2.0.jar \
    examples/test_fixedwidth_file_metadata.py \
    --input /data/fixedwidth_4gb.txt \
    --rows 25414007
```

The exact file size will depend on the header and line delimiters.

---

# Example Project Structure

The project structure is organized around the Scala DataSource implementation and PySpark examples.

```text
spark-fixedwidth/
│
├── src/
│   └── main/
│       ├── scala/
│       │   └── com/
│       │       └── example/
│       │           └── spark/
│       │               └── fixedwidth/
│       │                   ├── FixedWidthProvider.scala
│       │                   ├── FixedWidthOptions.scala
│       │                   ├── FixedWidthRelation.scala
│       │                   ├── FixedWidthParser.scala
│       │                   ├── FixedWidthSchema.scala
│       │                   ├── FixedWidthTypeParser.scala
│       │                   ├── HeaderReader.scala
│       │                   └── FilePathTextInputFormat.scala
│       │
│       └── resources/
│           └── META-INF/
│               └── services/
│                   └── org.apache.spark.sql.sources.DataSourceRegister
│
├── examples/
│   └── test_fixedwidth_file_metadata.py
│
├── build.sbt
├── build.sh # this is local development easy to use as build (prefer to use make file instead)
├── README.md
└── .gitignore
```

---

# Performance Considerations

When working with large fixed-width files, consider the following.

## 1. Encoding

Choose the correct encoding for the input file.

For example:

```python
.option("encoding", "ISO-8859-1")
```

For single-byte encodings such as ISO-8859-1, a character occupies one byte.

For UTF-8, characters can occupy multiple bytes.

**Important:** Field widths must match the byte layout expected by the parser. Do not assume that a UTF-8 character always occupies one byte.

## 2. Partitioning

Spark parallelism depends on the number of input partitions and available cluster resources.

Inspect the number of partitions:

```python
print(df.rdd.getNumPartitions())
```

For large files, avoid assuming that increasing the number of executors automatically improves performance. Input split sizes and storage throughput also matter.

## 3. Avoid unnecessary actions

Operations such as:

```python
df.collect()
```

and:

```python
df.toPandas()
```

can exhaust driver memory when used on large datasets.

Prefer distributed operations:

```python
df.count()
```

```python
df.write.parquet("/data/output/contracts")
```

## 4. Metadata processing

The current metadata reader reads file headers on the driver.

This is suitable for initial use cases and a modest number of input files. For very large file collections, a distributed metadata discovery and extraction implementation would be a useful future improvement.

---

# Limitations and Future Improvements

Spark FixedWidth v0.2.0 establishes the initial DataSource and file-metadata handling capabilities.

Potential future improvements include:

- Distributed metadata extraction for very large numbers of files.
- Better support for complex multi-line headers.
- More flexible timestamp parsing.
- Additional malformed-record handling and error reporting.
- Explicit malformed-record output instead of dropping records.
- Improved partition and split-size configuration.
- Additional support for mainframe-specific encodings.
- Automated performance benchmarks against CSV and native Spark parsing.
- Support for more advanced file layouts and record types.

These are potential development directions, not claims of existing functionality.

---

# Version History

## v0.2.0

**File header and metadata support**

- Added `NONE`, `SKIP`, and `METADATA` header modes.
- Added file-level metadata parsing.
- Added separate `DATA` and `METADATA` output modes.
- Added configurable metadata field names, types, and widths.
- Added one metadata record per discovered physical file.
- Fixed Spark closure serialization in `FixedWidthRelation`.
- Added tests for business-data and metadata extraction.
- Improved support for testing existing files without regenerating them.

---

# License

Add your project's chosen license here before publishing the repository.

---

# Author

**J.Essadi**

---

**Spark FixedWidth — Read fixed-width files with the simplicity of Spark DataFrame APIs.**
