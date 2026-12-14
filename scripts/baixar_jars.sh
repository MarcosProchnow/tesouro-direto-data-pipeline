#!/usr/bin/env bash
# JARs do conector S3A para o Spark 3.5 (hadoop-client 3.3.4). Não são versionados (≈280 MB).
set -euo pipefail
mkdir -p "$(dirname "$0")/../jars" && cd "$(dirname "$0")/../jars"
curl -fLO https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar
curl -fLO https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar
