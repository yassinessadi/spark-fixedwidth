
package com.example.spark.fixedwidth

import java.util.Arrays

import org.apache.hadoop.io.{LongWritable, Text}
import org.apache.hadoop.mapred.TextInputFormat
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{Row, SQLContext}
import org.apache.spark.sql.sources.{BaseRelation, TableScan}
import org.apache.spark.sql.types.StructType

final class FixedWidthRelation(
    override val sqlContext: SQLContext,
    options: FixedWidthOptions,
    override val schema: StructType
) extends BaseRelation with TableScan {

  override def buildScan(): RDD[Row] = {

    // ------------------------------------------------------------
    // Driver side: extract all required values from the relation.
    // Do not access relation members inside the Spark closure.
    // ------------------------------------------------------------

    val sparkContext = sqlContext.sparkContext
    val inputPath = options.path

    // Local references captured by the closure.
    val parserOptions = options
    val parserSchema = schema

    // ------------------------------------------------------------
    // Read input using Hadoop TextInputFormat.
    // ------------------------------------------------------------

    val input: RDD[(LongWritable, Text)] =
      sparkContext.hadoopFile[
        LongWritable,
        Text,
        TextInputFormat
      ](inputPath)

    // ------------------------------------------------------------
    // Executor side: one parser per partition.
    // ------------------------------------------------------------

    input.mapPartitions { records =>

      val parser = new FixedWidthParser(
        parserOptions,
        parserSchema
      )

      records.flatMap { case (_, text) =>

        // Text.getBytes may return a larger backing array.
        // Copy only the valid bytes.
        val bytes = Arrays.copyOf(
          text.getBytes,
          text.getLength
        )

        if (bytes.isEmpty) {
          Iterator.empty
        } else {
          try {
            Iterator.single(parser.parse(bytes))

          } catch {
            case e: Exception
                if parserOptions.mode == "DROPMALFORMED" =>

              Iterator.empty
          }
        }
      }
    }
  }
}
