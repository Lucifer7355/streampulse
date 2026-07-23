#!/usr/bin/env bash
# Download Flink Kafka SQL connector for optional Flink SQL profile.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
LIB="$ROOT/flink-jobs/lib"
FLINK_VER=1.18.1
SCALA_VER=2.12
mkdir -p "$LIB"
curl -fsSL -o "$LIB/flink-sql-connector-kafka-${FLINK_VER}.jar" \
  "https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/${FLINK_VER}/flink-sql-connector-kafka-${FLINK_VER}.jar"
echo "Downloaded connectors into $LIB"
ls -lh "$LIB"
