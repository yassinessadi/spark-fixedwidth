# Fixed-width Spark parser benchmark

This package compares a Spark-native PySpark parser (`text` + `substring` +
casts) against the custom Scala DataSource (`format("fixedwidth")`).

## 1. Build the Scala DataSource

From your Scala project:

```bash
sbt -Dspark.version=3.3.3 clean package
```

Set the JAR path to the generated artifact, for example:

```bash
JAR="$HOME/Public/fixedwidth/spark-fixedwidth/target/scala-2.12/spark-fixedwidth_2.12-0.1.0.jar"
```

## 2. Run the benchmark

Copy `benchmark_fixedwidth.py` to the machine containing the input file and run:

```bash
spark-submit \
  --master local[*] \
  --jars "$JAR" \
  benchmark_fixedwidth.py \
  --input ./fixedwidth_test.txt \
  --names contract_id,customer_id,amount,contract_date,status \
  --widths 12,15,14,8,1 \
  --types 'string,long,decimal(18,2),date,string' \
  --encoding ISO-8859-1 \
  --date-format yyyyMMdd \
  --warmups 1 \
  --runs 3
```

The example schema and widths match the sample discussed previously. Change
them to the actual file layout. Ensure the Scala parser's date pattern and
malformed-row behavior match the PySpark parser.

## 3. Important fairness rules

- Use the same physical input file for both readers.
- Use identical field widths, output types, trimming, encoding, header handling,
  and malformed-row behavior.
- Run on an otherwise idle machine.
- Do not use `show()` as a performance test.
- The benchmark calculates a row count and a checksum over every parsed column,
  forcing evaluation of the projected fields.
- The script does not cache the DataFrames, so each measured run reads and parses
  the file again. The operating-system page cache may make later runs faster;
  alternating execution order helps, but does not eliminate this effect.
- Compare fingerprints first. If the fingerprints differ, fix semantic
  differences before comparing timings.
- Start with one warm-up and three measured runs; use five or more measured runs
  for a more stable result.
- Run the benchmark on 5 GB, 10 GB, and 20 GB files if available.
- This is a parse-and-aggregate benchmark. If your production pipeline writes
  Parquet/Iceberg, run a second end-to-end test where both parsers write the
  same output format with the same compression and partitioning.

## 4. Scala option names

The Scala reader uses these options in `scala_reader()`:

- `path`
- `encoding`
- `fieldNames`
- `fieldWidths`
- `fieldTypes`
- `mode`
- `dateFormat`
- `header`
- `trim`

These are based on the DataSource option names previously discussed. If your
actual `FixedWidthOptions` implementation expects different names (for example
`widths` instead of `fieldWidths`) or does not support `header` / `trim`, edit
that options dictionary to match the source. Do not silently benchmark different
semantics.

## 5. Reading the result

The CSV contains elapsed seconds, rows/second, row count, and checksum for every
measured run. Use the median time rather than the fastest run. A matching
fingerprint indicates the same row count and aggregate hash for this test; it
is a useful equivalence check, not a formal proof of identical rows.
