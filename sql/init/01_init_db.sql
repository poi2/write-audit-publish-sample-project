-- データベース初期化スクリプト

-- レプリケーション用ユーザー作成
CREATE USER debezium WITH REPLICATION PASSWORD 'debezium';
GRANT CONNECT ON DATABASE pochitto_ehon_db TO debezium;

-- データベース切り替え
\c pochitto_ehon_db;

-- スキーマ権限設定
GRANT USAGE ON SCHEMA public TO debezium;
GRANT CREATE ON SCHEMA public TO debezium;

-- テーブル作成権限
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO debezium;

-- レプリケーション設定
SELECT pg_create_logical_replication_slot('debezium_slot', 'pgoutput');
CREATE PUBLICATION dbz_publication FOR ALL TABLES;