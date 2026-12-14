#!/usr/bin/env bash
# Cria os tópicos e registra os conectores (JDBC Source + S3 Sink) no Kafka Connect.
set -euo pipefail
cd "$(dirname "$0")/.."
CONNECT=${CONNECT_URL:-http://localhost:8083}

for t in postgres-dadostesouroipca postgres-dadostesouropre; do
  docker exec broker kafka-topics --bootstrap-server broker:29092 \
    --create --if-not-exists --topic "$t" --partitions 1 --replication-factor 1
done

for f in connectors/source/*.config connectors/sink/*.config; do
  echo "Registrando $f"
  curl -s -X POST -H "Content-Type: application/json" --data @"$f" "$CONNECT/connectors"; echo
done

sleep 10
for c in $(curl -s "$CONNECT/connectors" | tr -d '[]"' | tr ',' ' '); do
  echo "$c: $(curl -s "$CONNECT/connectors/$c/status" | grep -o '"state":"[A-Z]*"' | head -1)"
done
