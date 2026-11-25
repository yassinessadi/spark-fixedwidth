import org.apache.spark.sql.SparkSession

object ReadFixedWidth {
  def main(args: Array[String]): Unit = {
    require(args.length == 1, "Usage: ReadFixedWidth <HDFS input path>")

    val spark = SparkSession.builder()
      .appName("Read fixed-width file")
      .getOrCreate()

    val df = spark.read
      .format("fixedwidth")
      .option("encoding", "ISO-8859-1")
      .option("fieldNames", "contract_id,customer_id,amount,contract_date,status")
      .option("fieldWidths", "12,15,14,8,1")
      .option("fieldTypes", "string,long,decimal(18,2),date,string")
      .option("nullable", "false,false,true,true,true")
      .option("dateFormat", "yyyyMMdd")
      .option("mode", "FAILFAST")
      .load(args(0))

    df.printSchema()
    df.show(20, truncate = false)

    spark.stop()
  }
}
