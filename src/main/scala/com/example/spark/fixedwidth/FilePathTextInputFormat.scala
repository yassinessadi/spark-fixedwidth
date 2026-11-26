
package com.example.spark.fixedwidth

import org.apache.hadoop.io.{LongWritable, Text}
import org.apache.hadoop.mapred._

/**
 * Hadoop record key containing the source file and byte offset.
 */
final class FilePathOffset()
    extends org.apache.hadoop.io.WritableComparable[FilePathOffset]
    with Serializable {

  private val filePath = new Text()
  private var offset: Long = 0L

  def set(path: String, position: Long): Unit = {
    filePath.set(path)
    offset = position
  }

  def path: String = filePath.toString

  def getOffset: Long = offset

  override def write(out: java.io.DataOutput): Unit = {
    filePath.write(out)
    out.writeLong(offset)
  }

  override def readFields(in: java.io.DataInput): Unit = {
    filePath.readFields(in)
    offset = in.readLong()
  }

  override def compareTo(other: FilePathOffset): Int = {
    val result = filePath.compareTo(other.filePath)

    if (result != 0) result
    else java.lang.Long.compare(offset, other.offset)
  }
}

/**
 * TextInputFormat preserving file path and record offset.
 */
final class FilePathTextInputFormat
    extends FileInputFormat[FilePathOffset, Text] {

  override def getRecordReader(
      split: InputSplit,
      job: JobConf,
      reporter: Reporter
  ): RecordReader[FilePathOffset, Text] = {

    val fileSplit = split.asInstanceOf[FileSplit]

    val reader = new LineRecordReader(job, fileSplit)

    new RecordReader[FilePathOffset, Text] {

      private val sourcePath =
        fileSplit.getPath.toString

      override def createKey(): FilePathOffset =
        new FilePathOffset()

      override def createValue(): Text =
        new Text()

      override def next(
          key: FilePathOffset,
          value: Text
      ): Boolean = {

        val position = new LongWritable()

        val hasNext = reader.next(position, value)

        if (hasNext) {
          key.set(sourcePath, position.get)
        }

        hasNext
      }

      override def getPos: Long =
        reader.getPos

      override def getProgress: Float =
        reader.getProgress

      override def close(): Unit =
        reader.close()
    }
  }
}
