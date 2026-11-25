# spark-fixedwidth

A minimal Spark DataSource V1 fixed-width reader for Spark 3.3.2 / 3.3.3
and Scala 2.12. It reads Hadoop `TextInputFormat` records, so HDFS paths
and Hadoop-supported compression codecs (including Hadoop Snappy, when
installed/configured on the cluster) are handled by Hadoop.

## Build

```bash
sbt -Dspark.version=3.3.2 clean package
# or
sbt -Dspark.version=3.3.3 clean package
```

Output: `target/scala-2.12/spark-fixedwidth_2.12-0.1.0.jar`

## Use

```scala
val df = spark.read
  .format("fixedwidth")
  .option("encoding", "ISO-8859-1")
  .option("fieldNames", "contract_id,customer_id,amount,contract_date,status")
  .option("fieldWidths", "12,15,14,8,1")
  .option("fieldTypes", "string,long,decimal(18,2),date,string")
  .option("nullable", "false,false,true,true,true")
  .option("dateFormat", "yyyyMMdd")
  .option("trim", "true")
  .option("mode", "FAILFAST")
  .load("hdfs:///data/landing/client.txt")
```

Or provide a Spark schema:

```scala
import org.apache.spark.sql.types._

val schema = StructType(Seq(
  StructField("contract_id", StringType, nullable = false),
  StructField("customer_id", LongType, nullable = false),
  StructField("amount", DecimalType(18, 2), nullable = true),
  StructField("contract_date", DateType, nullable = true),
  StructField("status", StringType, nullable = true)
))

val df = spark.read
  .schema(schema)
  .format("fixedwidth")
  .option("encoding", "ISO-8859-1")
  .option("fieldWidths", "12,15,14,8,1")
  .option("dateFormat", "yyyyMMdd")
  .load("hdfs:///data/landing/client.snappy")
```

## Options

| Option | Required | Default | Meaning |
|---|---:|---|---|
| `fieldNames` | when no `.schema()` | — | Comma-separated field names |
| `fieldWidths` | yes | — | Comma-separated **byte** widths |
| `fieldTypes` | when no `.schema()` | — | `string,int,long,short,float,double,boolean,date,timestamp,decimal(p,s)` |
| `nullable` | no | all `true` | Comma-separated booleans |
| `encoding` | no | `UTF-8` | JVM charset, e.g. `ISO-8859-1`, `windows-1252` |
| `dateFormat` | no | `yyyyMMdd` | Date pattern |
| `timestampFormat` | no | `yyyy-MM-dd HH:mm:ss` | Timestamp pattern |
| `trim` | no | `true` | Trim field values |
| `nullValue` | no | empty string | Additional null marker |
| `mode` | no | `FAILFAST` | `FAILFAST` or `DROPMALFORMED` |
| `recordLength` | no | sum of widths | Expected record byte length |

## Important behavior and limitations

* Widths are **bytes**, not Unicode character counts. This is suitable for
  byte-positioned mainframe layouts. UTF-8 multibyte characters must not
  straddle field boundaries.
* This first version treats each line as one record (LF/CRLF). It is not
  suitable for binary fixed-length records without line delimiters.
* Hadoop `TextInputFormat` uses Hadoop codecs by file extension. A `.snappy`
  file must be a Hadoop Snappy-compressed stream and the Snappy codec/native
  library must be available on the cluster.
* Standard Hadoop Snappy streams are generally not splittable. A single
  large `.snappy` file can therefore have limited parallelism. Multiple files
  can be processed in parallel.
* `FAILFAST` fails the task on malformed records or conversion errors.
  `DROPMALFORMED` drops those records. A production PERMISSIVE mode with a
  corrupt-record column/quarantine output is intentionally not claimed here.
* This is DataSource V1 `TableScan`; column pruning and predicate pushdown
  are not implemented yet.
* The reader uses Hadoop's configured filesystem, so configure `core-site.xml`,
  `hdfs-site.xml`, codec libraries and credentials in the Spark/YARN environment.

## Submit

```bash
spark-submit \
  --master yarn \
  --deploy-mode cluster \
  --jars target/scala-2.12/spark-fixedwidth_2.12-0.1.0.jar \
  your-application.jar
```

The library must be available to both driver and executors. When building
against Spark 3.3.x, keep Spark dependencies `provided`.
