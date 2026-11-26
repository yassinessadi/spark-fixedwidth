
package com.example.spark.fixedwidth

import java.io.ByteArrayOutputStream

import scala.collection.mutable

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileStatus, Path}
import org.apache.spark.sql.Row

object HeaderReader {

  /**
   * Reads and parses the first line of every input file.
   *
   * Returns:
   *
   * Map(
   *   "/data/file1.txt" -> Row(...),
   *   "/data/file2.txt" -> Row(...)
   * )
   */
  def read(
      inputPath: String,
      options: FixedWidthOptions,
      configuration: Configuration
  ): Map[String, Row] = {

    require(
      options.headerMode == "METADATA",
      "HeaderReader requires headerMode=METADATA"
    )

    val files = resolveFiles(
      inputPath,
      configuration
    )

    require(
      files.nonEmpty,
      s"No input files found: $inputPath"
    )

    val parser = new FixedWidthParser(
      options,
      StructTypeEmpty.schema
    )

    val results = mutable.Map.empty[String, Row]

    files.foreach { file =>

      val headerBytes = readFirstLine(
        file,
        configuration
      )

      val metadata = parser.parseHeader(
        headerBytes
      )

      results.put(
        file.toString,
        metadata
      )
    }

    results.toMap
  }

  /**
   * Read only the first line as raw bytes.
   *
   * Preserves byte-based fixed-width positions.
   * Removes the line terminator, not field padding.
   */
  private def readFirstLine(
      path: Path,
      configuration: Configuration
  ): Array[Byte] = {

    val fs = path.getFileSystem(configuration)
    val input = fs.open(path)

    val output = new ByteArrayOutputStream()

    try {

      var current = input.read()

      while (current != -1 && current != 10) {

        output.write(current)
        current = input.read()
      }

      val bytes = output.toByteArray

      // Remove Windows CR from CRLF.
      if (bytes.nonEmpty && bytes.last == 13) {
        bytes.dropRight(1)
      } else {
        bytes
      }

    } finally {
      input.close()
    }
  }

  /**
   * Resolves:
   * - explicit file paths
   * - wildcard paths
   * - directories recursively
   * - comma-separated input paths
   */
  private def resolveFiles(
      inputPath: String,
      configuration: Configuration
  ): Seq[Path] = {

    val results = mutable.ArrayBuffer.empty[Path]

    def visit(status: FileStatus): Unit = {

      val path = status.getPath

      if (status.isDirectory) {

        val fs = path.getFileSystem(configuration)

        fs.listStatus(path)
          .filterNot { child =>
            val name = child.getPath.getName
            name.startsWith("_") || name.startsWith(".")
          }
          .foreach(visit)

      } else {

        results += path
      }
    }

    inputPath.split(",").map(_.trim).filter(_.nonEmpty).foreach {
      pattern =>

        val path = new Path(pattern)
        val fs = path.getFileSystem(configuration)

        val statuses = fs.globStatus(path)

        if (statuses == null || statuses.isEmpty) {
          throw new IllegalArgumentException(
            s"No files found for path: $pattern"
          )
        }

        statuses.foreach(visit)
    }

    results.distinct.toSeq
  }

  /**
   * Empty schema used only to initialize the shared parser.
   */
  private object StructTypeEmpty {
    val schema = org.apache.spark.sql.types.StructType(Seq.empty)
  }
}
