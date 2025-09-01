#!/bin/bash

# Debezium コネクタ設定スクリプト

echo "Waiting for Debezium Connect to be ready..."

# Debeziumの起動を待機
until curl -f http://localhost:8083/connectors; do
  echo "Waiting for Debezium Connect..."
  sleep 5
done

echo "Debezium Connect is ready. Setting up PostgreSQL connector..."

# PostgreSQLコネクタを作成
curl -i -X POST -H "Accept:application/json" -H "Content-Type:application/json" \
  http://localhost:8083/connectors/ \
  -d @config/debezium/postgres-connector.json

echo "PostgreSQL connector setup completed."

# コネクタの状態を確認
echo "Checking connector status..."
curl -s http://localhost:8083/connectors/postgres-connector/status | jq .