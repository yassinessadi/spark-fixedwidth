
package com.example.spark.fixedwidth

import java.util.Arrays

import org.apache.hadoop.io.Text
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.Row
import org.apache.spark.sql.SQLContext
import org.apache.spark.sql.sources.BaseRelation
import org.apache.spark.sql.sources.TableScan
import org.apache.spark.sql.types.StructType

class FixedWidthRelation(
    override val sqlContext: SQLContext,
    options: FixedWidthOptions,
    dataSchema: StructType,
    override val schema: StructType
) extends BaseRelation
    with TableScan {

  override def buildScan(): RDD[Row] = {

    val sc = sqlContext.sparkContext

    println(
      s"""
         |[FixedWidth] output=${options.output}
         |[FixedWidth] headerMode=${options.headerMode}
         |[FixedWidth] inputPath=${options.path}
         |""".stripMargin
    )

    // ------------------------------------------------------------
    // METADATA output: one row per physical file
    // ------------------------------------------------------------
    if (options.output == "METADATA") {

      val metadataByFile = HeaderReader.read(
        options.path,
        options,
        sc.hadoopConfiguration
      )

      println(
        s"[FixedWidth] Metadata files discovered: ${metadataByFile.size}"
      )

      val metadataRows = metadataByFile.values.toSeq

      sc.parallelize(
        metadataRows,
        math.max(1, metadataRows.size)
      )

    } else {

      // ----------------------------------------------------------
      // DATA output: parse business records only
      // ----------------------------------------------------------

      // Capture local serializable values.
      // Do not reference `this` inside mapPartitions.
      val inputPath = options.path
      val fixedOptions = options
      val fixedSchema = dataSchema

      val input: RDD[(FilePathOffset, Text)] =
        sc.hadoopFile[
          FilePathOffset,
          Text,
          FilePathTextInputFormat
        ](inputPath)

      input.mapPartitions { records =>

        // One parser per partition.
        val parser = new FixedWidthParser(
          fixedOptions,
          fixedSchema
        )

        records.flatMap {
          case (key, text) =>

            // The first physical line has offset 0.
            val isHeaderLine =
              (fixedOptions.headerMode == "SKIP" ||
               fixedOptions.headerMode == "METADATA") &&
              key.getOffset == 0L

            // Ignore header and empty records.
            if (isHeaderLine || text.getLength == 0) {

              Iterator.empty

            } else {

              val bytes = Arrays.copyOf(
                text.getBytes,
                text.getLength
              )

              try {

                Iterator.single(
                  parser.parse(bytes)
                )

              } catch {

                case _: Exception
                    if fixedOptions.mode == "DROPMALFORMED" =>

                  Iterator.empty
              }
            }
        }
      }
    }
  }
}
