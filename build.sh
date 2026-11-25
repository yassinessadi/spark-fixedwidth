
#!/usr/bin/env bash

set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
VENV_DIR="/home/e7/Public/cobol-parser/cobrix-pyspark/.venv"

export JAVA_HOME=/usr/lib/jvm/temurin-11-jdk
export SPARK_HOME=/home/e7/spark-3.3.3

export PATH="$JAVA_HOME/bin:$SPARK_HOME/bin:$PATH"


export PYSPARK_PYTHON="$VENV_DIR/bin/python"
export PYSPARK_DRIVER_PYTHON="$VENV_DIR/bin/python"


# Build configuration
SPARK_VERSION="3.3.3"
SCALA_VERSION="2.12"
PROJECT_NAME="spark-fixedwidth"
PROJECT_VERSION="0.1.0"

echo "=========================================="
echo " Scala Spark DataSource Build"
echo "=========================================="

# Validate environment
[[ -d "$JAVA_HOME" ]] || {
    echo "ERROR: JAVA_HOME does not exist: $JAVA_HOME"
    exit 1
}

[[ -d "$SPARK_HOME" ]] || {
    echo "ERROR: SPARK_HOME does not exist: $SPARK_HOME"
    exit 1
}

command -v sbt >/dev/null 2>&1 || {
    echo "ERROR: sbt is not installed"
    exit 1
}

command -v jar >/dev/null 2>&1 || {
    echo "ERROR: jar command is not available"
    exit 1
}

cd "$PROJECT_DIR"

echo ""
echo "Java:"
java -version

echo ""
echo "Spark:"
"$SPARK_HOME/bin/spark-submit" --version

echo ""
echo "SBT:"
sbt --version

echo ""
echo "=========================================="
echo " Cleaning project"
echo "=========================================="

sbt clean

echo ""
echo "=========================================="
echo " Compiling Scala sources"
echo "=========================================="

sbt -Dspark.version="$SPARK_VERSION" compile

echo ""
echo "=========================================="
echo " Running tests"
echo "=========================================="

sbt -Dspark.version="$SPARK_VERSION" test

echo ""
echo "=========================================="
echo " Packaging JAR"
echo "=========================================="

sbt -Dspark.version="$SPARK_VERSION" package

echo ""
echo "=========================================="
echo " Verifying JAR"
echo "=========================================="

JAR_FILE="$PROJECT_DIR/target/scala-${SCALA_VERSION}/${PROJECT_NAME}_${SCALA_VERSION}-${PROJECT_VERSION}.jar"

if [[ ! -f "$JAR_FILE" ]]; then
    echo "ERROR: Expected JAR was not generated:"
    echo "$JAR_FILE"
    echo ""
    echo "Available JAR files:"
    find target -name '*.jar' -print
    exit 1
fi

echo "JAR: $JAR_FILE"

echo ""
echo "Checking DataSource registration:"

jar tf "$JAR_FILE" | grep -F \
    'META-INF/services/org.apache.spark.sql.sources.DataSourceRegister' \
    || {
        echo "ERROR: DataSource service registration missing"
        exit 1
    }

echo ""
echo "Checking provider class:"

jar tf "$JAR_FILE" | grep -E \
    'FixedWidthProvider.class$' \
    || {
        echo "ERROR: FixedWidthProvider class missing"
        exit 1
    }

echo ""
echo "=========================================="
echo " Build completed successfully"
echo "=========================================="

echo ""
echo "Generated JAR:"
echo "$JAR_FILE"
