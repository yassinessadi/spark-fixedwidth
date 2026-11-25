package com.example.spark.fixedwidth

import java.nio.ByteBuffer
import java.nio.charset.{CodingErrorAction, Charset}
import java.sql.{Date, Timestamp}
import java.time.LocalDate
import java.time.format.DateTimeFormatter

import org.apache.spark.sql.Row
import org.apache.spark.sql.types._

final class FixedWidthParser(options: FixedWidthOptions, schema: StructType) extends Serializable {
  private val ranges: Seq[(Int, Int)] = {
    var offset = 0
    options.widths.map { width =>
      val start = offset
      offset += width
      (start, offset)
    }
  }

  @transient private lazy val decoder = Charset.forName(options.encoding)
    .newDecoder()
    .onMalformedInput(CodingErrorAction.REPORT)
    .onUnmappableCharacter(CodingErrorAction.REPORT)

  def parse(record: Array[Byte]): Row = {
    if (record.length != options.expectedRecordLength) {
      throw new IllegalArgumentException(
        s"Record length ${record.length}; expected ${options.expectedRecordLength}")
    }

    val values = schema.fields.zip(ranges).map { case (field, (start, end)) =>
      val buffer = ByteBuffer.wrap(record, start, end - start).slice()
      val raw = decoder.reset().decode(buffer).toString
      val value = if (options.trim) raw.trim else raw

      if (value.isEmpty || value == options.nullValue) {
        if (!field.nullable) {
          throw new IllegalArgumentException(s"Non-nullable field '${field.name}' is empty")
        }
        null
      } else {
        convert(value, field.dataType, field.name)
      }
    }

    Row.fromSeq(values)
  }

  private def convert(value: String, dataType: DataType, fieldName: String): Any = {
    try {
      dataType match {
        case StringType => value
        case IntegerType => value.toInt
        case LongType => value.toLong
        case ShortType => value.toShort
        case FloatType => value.toFloat
        case DoubleType => value.toDouble
        case BooleanType =>
          value.toLowerCase(java.util.Locale.ROOT) match {
            case "true" | "1" | "y" | "yes" => true
            case "false" | "0" | "n" | "no" => false
            case _ => throw new IllegalArgumentException(s"Invalid boolean '$value'")
          }
        case DateType =>
          Date.valueOf(LocalDate.parse(value, DateTimeFormatter.ofPattern(options.dateFormat)))
        case TimestampType =>
          Timestamp.valueOf(value)
        case d: DecimalType =>
          val decimal = new java.math.BigDecimal(value)
            .setScale(d.scale, java.math.RoundingMode.UNNECESSARY)
          require(decimal.precision <= d.precision,
            s"Decimal precision overflow for '$value' (decimal(${d.precision},${d.scale}))")
          decimal
        case other =>
          throw new IllegalArgumentException(s"Unsupported Spark type $other")
      }
    } catch {
      case e: Exception =>
        throw new IllegalArgumentException(
          s"Cannot convert field '$fieldName' value '$value' to $dataType: ${e.getMessage}", e)
    }
  }
}
