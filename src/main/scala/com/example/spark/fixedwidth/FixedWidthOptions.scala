package com.example.spark.fixedwidth

import java.nio.charset.Charset
import java.util.Locale

import org.apache.spark.sql.types._

final case class FixedWidthOptions(
    path: String,
    encoding: String,
    widths: Seq[Int],
    mode: String,
    trim: Boolean,
    nullValue: String,
    dateFormat: String,
    timestampFormat: String,
    expectedRecordLength: Int,
    headerMode: String,
    metadataWidths: Seq[Int],
    metadataSchema: StructType,
    output: String
) extends Serializable

object FixedWidthOptions {

  def apply(
      parameters: Map[String, String],
      schema: StructType
  ): FixedWidthOptions = {

    val p = parameters.map {
      case (k, v) => k.toLowerCase(Locale.ROOT) -> v
    }

    def get(key: String, default: String): String =
      p.getOrElse(key.toLowerCase(Locale.ROOT), default)

    def required(key: String): String =
      p.getOrElse(
        key.toLowerCase(Locale.ROOT),
        throw new IllegalArgumentException(s"Missing required option '$key'")
      )

    val path = p.get("path").orElse(p.get("paths")).getOrElse(
      throw new IllegalArgumentException("Missing input path. Use .load(path).")
    )

    val headerMode = p.get("headermode") match {
      case Some(value) => value.trim.toUpperCase(Locale.ROOT)
      case None =>
        if (get("skipHeader", "false").toBoolean) "SKIP" else "NONE"
    }

    require(
      Set("NONE", "SKIP", "METADATA").contains(headerMode),
      s"Unsupported headerMode '$headerMode'"
    )

    val output = get("output", "DATA").trim.toUpperCase(Locale.ROOT)
    require(Set("DATA", "METADATA").contains(output),
      s"Unsupported output '$output'; expected DATA or METADATA")

    if (output == "METADATA") {
      require(headerMode == "METADATA",
        "output=METADATA requires headerMode=METADATA")
    }

    val widths = required("fieldwidths")
      .split(",", -1).map(_.trim.toInt).toSeq

    require(widths.nonEmpty && widths.forall(_ > 0),
      "fieldWidths must contain positive widths")
    require(widths.length == schema.length,
      s"fieldWidths has ${widths.length} entries but schema has ${schema.length} fields")

    val expected = get("recordLength", widths.sum.toString).toInt
    require(expected == widths.sum,
      "recordLength must equal the sum of fieldWidths")

    val metadataSchema: StructType =
      if (headerMode == "METADATA") {
        val names = required("metadataFieldNames")
          .split(",", -1).map(_.trim).toSeq
        val types = FixedWidthSchema.splitTopLevel(
          required("metadataFieldTypes")
        )
        val metadataWidths = required("metadataFieldWidths")
          .split(",", -1).map(_.trim.toInt).toSeq

        require(names.nonEmpty && names.forall(_.nonEmpty),
          "metadataFieldNames cannot contain empty names")
        require(names.distinct.length == names.length,
          "metadataFieldNames must be unique")
        require(names.length == types.length,
          "metadataFieldNames and metadataFieldTypes must have the same length")
        require(names.length == metadataWidths.length,
          "metadataFieldNames and metadataFieldWidths must have the same length")
        require(metadataWidths.forall(_ > 0),
          "All metadata field widths must be positive")

        StructType(names.indices.map { i =>
          StructField(names(i), FixedWidthTypeParser.parse(types(i)), nullable = true)
        })
      } else {
        StructType(Seq.empty)
      }

    val metadataWidths =
      if (headerMode == "METADATA") {
        required("metadataFieldWidths")
          .split(",", -1).map(_.trim.toInt).toSeq
      } else Seq.empty[Int]

    val encoding = get("encoding", "UTF-8")
    Charset.forName(encoding)

    val mode = get("mode", "FAILFAST").toUpperCase(Locale.ROOT)
    require(Set("FAILFAST", "DROPMALFORMED").contains(mode),
      s"Unsupported mode '$mode'")

    FixedWidthOptions(
      path = path,
      encoding = encoding,
      widths = widths,
      mode = mode,
      trim = get("trim", "true").toBoolean,
      nullValue = get("nullValue", ""),
      dateFormat = get("dateFormat", "yyyyMMdd"),
      timestampFormat = get("timestampFormat", "yyyy-MM-dd HH:mm:ss"),
      expectedRecordLength = expected,
      headerMode = headerMode,
      metadataWidths = metadataWidths,
      metadataSchema = metadataSchema,
      output = output
    )
  }
}
