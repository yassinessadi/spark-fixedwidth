
# read_fixedwidth.py

import sys
from pyspark.sql import SparkSession


def main():
    input_path = (
        sys.argv[1]
        if len(sys.argv) > 1
        else "./fixedwidth_test.txt"
    )

    spark = (
        SparkSession.builder
        .appName("Local Fixed Width Test")
        .master("local[*]")
        .getOrCreate()
    )

    try:
        df = (
            spark.read
            .format("fixedwidth")
            .option("encoding", "ISO-8859-1")
            .option(
                "fieldNames",
                "contract_id,customer_id,amount,contract_date,status"
            )
            .option("fieldWidths", "12,15,14,8,1")
            .option(
                "fieldTypes",
                "string,long,decimal(18,2),date,string"
            )
            .option("nullable", "false,false,true,true,true")
            .option("dateFormat", "yyyyMMdd")
            .option("mode", "FAILFAST")
            .load(input_path)
        )

        df.printSchema()
        df.show(20, truncate=False)

        print(f"Total rows: {df.count()}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
