#!/usr/bin/env bash


# """
# Script: $.py

# Description:
#     Generates a synthetic Micro Focus-style binary test file
#     using the EcoPass 2-byte record header format.

# Author:
#     jane

# Maintained by:
#     jane
# """

set -euo pipefail


export JAVA_HOME=/usr/lib/jvm/temurin-11-jdk
export SPARK_HOME=/home/e7/spark-3.3.3

export PATH="$JAVA_HOME/bin:$SPARK_HOME/bin:$PATH"

export PYSPARK_PYTHON="$/home/e7/Public/cobol-parser/cobrix-pyspark/.venv/bin/python"
export PYSPARK_DRIVER_PYTHON="/home/e7/Public/cobol-parser/cobrix-pyspark/.venv/bin/python"

$SPARK_HOME/bin/spark-submit --version


echo "=== Java version ==="
java -version

echo "=== Test JAR with spark-submit ==="

# spark-submit \
#   --master local[*] \
#   --jars target/scala-2.12/spark-fixedwidth_2.12-0.1.0.jar \
#   ./fixedwidth_benchmark/benchmark_fixedwidth.py \
#   --input ./fixedwidth_20cols_4gb.txt \
#   --names contract_id,customer_id,amount,contract_date,status,branch_id,currency,product_code,account_no,balance,rate,term_months,installment,start_date,end_date,country,channel,risk_score,active_flag,reference \
#   --widths 12,15,14,8,1,5,3,12,16,16,7,3,12,8,8,2,2,3,1,20 \
#   --types 'string,long,decimal(18,2),date,string,int,string,string,string,decimal(18,2),decimal(7,2),int,decimal(12,2),date,date,string,string,int,string,string' \
#   --encoding ISO-8859-1 \
#   --date-format yyyyMMdd \
#   --mode FAILFAST \
#   --warmups 2 \
#   --runs 5

"$SPARK_HOME/bin/spark-submit"  \
  --jars target/scala-2.12/spark-fixedwidth_2.12-0.1.0.jar \
  ./examples/test_fixedwidth_file_metadata.py \
  --input ./fixedwidth_metadata_test.txt \
  --rows 25414007

# "$SPARK_HOME/bin/spark-submit" \
#     --master local[*] \
#     --jars "$(realpath target/scala-2.12/spark-fixedwidth_2.12-0.1.0.jar)" \
#     ./examples/read_fixedwidth.py \
#     --input ./fixedwidth_20cols_4gb.txt \
#     --output ./credit_csv/ \
#     --format csv

# $PYSPARK_DRIVER_PYTHON ./examples/generate_fixedwidth.py
# $PYSPARK_DRIVER_PYTHON ./examples/native_test.py
echo "=== Test completed ==="