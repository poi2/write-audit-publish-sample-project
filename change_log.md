# Change Log

## 2025-08-31

### 環境設定ファイルの作成
- `.env`: 全サービスの環境変数設定
- `config/postgres/postgresql.conf`: PostgreSQL設定（論理レプリケーション有効化）
- `config/postgres/pg_hba.conf`: PostgreSQL認証設定
- `config/debezium/postgres-connector.json`: Debeziumコネクタ設定

**技術詳細:**
- PostgreSQLでwal_level=logicalを設定してDebezium用のCDCを有効化
- Debeziumコネクタでrequest_eventテーブルをrequest-eventsトピックにルーティング
- 各サービス間の接続情報を環境変数で統一管理