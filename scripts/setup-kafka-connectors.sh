#!/bin/bash

# Kafka Connect コネクタ設定スクリプト

echo "Waiting for Kafka Connect to be ready..."

# Kafka Connectの起動を待機
until curl -f http://localhost:8083/connectors; do
  echo "Waiting for Kafka Connect..."
  sleep 5
done

echo "Kafka Connect is ready. Setting up connectors..."

# PostgreSQL connector (Debezium)を作成
echo "Setting up PostgreSQL connector..."
curl -i -X POST -H "Accept:application/json" -H "Content-Type:application/json" \
  http://localhost:8083/connectors/ \
  -d @config/debezium/postgres-connector.json

# 少し待機
sleep 5

# S3 Sink connectorを作成
echo "Setting up S3 Sink connector..."
curl -i -X POST -H "Accept:application/json" -H "Content-Type:application/json" \
  http://localhost:8083/connectors/ \
  -d @config/kafka-connect/s3-sink-connector.json

echo "Connectors setup completed."

# コネクタの状態を確認
echo "Checking connector status..."
echo "PostgreSQL connector:"
curl -s http://localhost:8083/connectors/postgres-connector/status | jq .

echo "S3 Sink connector:"
curl -s http://localhost:8083/connectors/s3-sink-connector/status | jq .

echo "All connectors are configured."