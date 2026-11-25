package com.example.spark.fixedwidth

import java.nio.charset.Charset

import org.apache.spark.sql.types.StructType

final case class FixedWidthOptions(
    path: String,
    encoding: String,
    widths: Seq[Int],
    mode: String,
    trim: Boolean,
    nullValue: String,
    dateFormat: String,
    timestampFormat: String,
    expectedRecordLength: Int
) extends Serializable


object FixedWidthOptions {
  def apply(parameters: Map[String, String], schema: StructType): FixedWidthOptions = {
    val p = parameters.map { case (k, v) => k.toLowerCase(LocaleRoot) -> v }

    def get(key: String, default: String): String = p.getOrElse(key.toLowerCase(LocaleRoot), default)
    def required(key: String): String =
      p.getOrElse(key.toLowerCase(LocaleRoot),
        throw new IllegalArgumentException(s"Missing required option '$key'"))

    val path = p.get("path").orElse(p.get("paths")).getOrElse(
      throw new IllegalArgumentException("Missing input path. Use .load(path)."))

    val widths = required("fieldwidths").split(",", -1).map(_.trim).map { x =>
      require(x.nonEmpty, "fieldWidths contains an empty item")
      x.toInt
    }.toSeq

    require(widths.nonEmpty, "fieldWidths cannot be empty")
    require(widths.forall(_ > 0), "All field widths must be positive")
    require(widths.length == schema.length,
      s"fieldWidths has ${widths.length} entries but schema has ${schema.length} fields")

    val encoding = get("encoding", "UTF-8")
    Charset.forName(encoding) // validate on driver

    val mode = get("mode", "FAILFAST").toUpperCase(LocaleRoot)
    require(Set("FAILFAST", "DROPMALFORMED").contains(mode),
      s"Unsupported mode '$mode'; supported modes: FAILFAST, DROPMALFORMED")

    val totalWidth = widths.sum
    val expected = get("recordLength", totalWidth.toString).toInt
    require(expected == totalWidth,
      s"recordLength=$expected but fieldWidths total=$totalWidth")

    FixedWidthOptions(
      path = path,
      encoding = encoding,
      widths = widths,
      mode = mode,
      trim = get("trim", "true").toBoolean,
      nullValue = get("nullValue", ""),
      dateFormat = get("dateFormat", "yyyyMMdd"),
      timestampFormat = get("timestampFormat", "yyyy-MM-dd HH:mm:ss"),
      expectedRecordLength = expected
    )
  }

  private val LocaleRoot = java.util.Locale.ROOT
}
