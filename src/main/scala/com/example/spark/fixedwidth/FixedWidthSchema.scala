
package com.example.spark.fixedwidth

import org.apache.spark.sql.types._

object FixedWidthSchema {

  /**
   * Splits comma-separated types while preserving commas inside
   * parameterized types, for example decimal(18,2).
   */
  private[fixedwidth] def splitTopLevel(
    value: String
    ): Seq[String] = {
    val parts = scala.collection.mutable.ArrayBuffer.empty[String]
    val current = new StringBuilder
    var depth = 0

    value.foreach {
      case '(' =>
        depth += 1
        current.append('(')

      case ')' =>
        depth -= 1
        require(
          depth >= 0,
          s"Invalid fieldTypes: unbalanced parentheses in '$value'"
        )
        current.append(')')

      case ',' if depth == 0 =>
        val item = current.toString.trim

        require(
          item.nonEmpty,
          s"Invalid fieldTypes: empty type in '$value'"
        )

        parts += item
        current.clear()

      case ch =>
        current.append(ch)
    }

    require(
      depth == 0,
      s"Invalid fieldTypes: unbalanced parentheses in '$value'"
    )

    val last = current.toString.trim

    require(
      last.nonEmpty,
      s"Invalid fieldTypes: empty type in '$value'"
    )

    parts += last
    parts.toSeq
  }

  def fromOptions(parameters: Map[String, String]): StructType = {

    val p = parameters.map {
      case (k, v) =>
        k.toLowerCase(java.util.Locale.ROOT) -> v
    }

    def required(key: String): String =
      p.getOrElse(
        key.toLowerCase(java.util.Locale.ROOT),
        throw new IllegalArgumentException(
          s"Missing required option '$key'"
        )
      )

    val names =
      required("fieldnames").split(",", -1).map(_.trim).toSeq

    val types =
      splitTopLevel(required("fieldtypes"))

    val nullable =
      p.get("nullable")
        .map(_.split(",", -1).map(_.trim.toBoolean).toSeq)
        .getOrElse(Seq.fill(names.length)(true))

    require(
      names.nonEmpty && names.forall(_.nonEmpty),
      "fieldNames cannot contain empty names"
    )

    require(
      names.distinct.length == names.length,
      "fieldNames must be unique"
    )

    require(
      names.length == types.length,
      s"fieldNames (${names.length}) and fieldTypes (${types.length}) must have the same number of entries"
    )

    require(
      names.length == nullable.length,
      s"nullable (${nullable.length}) and fieldNames (${names.length}) must have the same number of entries"
    )

    StructType(names.indices.map { i =>
      StructField(
        names(i),
        FixedWidthTypeParser.parse(types(i)),
        nullable(i)
      )
    })
  }
}
