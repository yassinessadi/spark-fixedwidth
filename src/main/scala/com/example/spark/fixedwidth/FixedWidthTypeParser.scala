package com.example.spark.fixedwidth

import org.apache.spark.sql.types._

object FixedWidthTypeParser {
  private val DecimalPattern = """(?i)decimal\(\s*(\d+)\s*,\s*(\d+)\s*\)""".r

  def parse(raw: String): DataType = raw.trim.toLowerCase match {
    case "string"    => StringType
    case "int"       => IntegerType
    case "integer"   => IntegerType
    case "long"      => LongType
    case "short"     => ShortType
    case "float"     => FloatType
    case "double"    => DoubleType
    case "boolean"   => BooleanType
    case "date"      => DateType
    case "timestamp" => TimestampType
    case DecimalPattern(p, s) =>
      val precision = p.toInt
      val scale = s.toInt
      require(precision >= 1 && precision <= 38, s"Invalid decimal precision: $precision")
      require(scale >= 0 && scale <= precision, s"Invalid decimal scale: $scale")
      DecimalType(precision, scale)
    case other =>
      throw new IllegalArgumentException(s"Unsupported fixed-width type: $other")
  }
}
