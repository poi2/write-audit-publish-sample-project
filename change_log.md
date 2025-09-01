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

### Docker Compose環境の構築
- `docker-compose.yml`: 全サービス（PostgreSQL, Kafka, Debezium, Spark, MinIO）の統合環境
- `sql/init/`: PostgreSQL初期化スクリプト（テーブル作成、権限設定）
- `scripts/setup-debezium.sh`: Debeziumコネクタ自動設定スクリプト

**技術詳細:**
- Confluentプラットフォーム（Kafka 7.4.0）を使用
- BitnameのSpark 3.5イメージでマスター/ワーカー構成
- PostgreSQL 15で論理レプリケーション設定
- MinIOをオブジェクトストレージとして構成

### Sparkアプリケーションの実装（監査ロジック）
- `spark-app/`: Java製Spark Streamingアプリケーション
- 4つの検証ロジック: 重複チェック、予算チェック、年齢チェック、理由チェック
- `AuditProcessor.java`: メインのストリーミング処理
- `AuditService.java`: ビジネスロジックの実装

**技術詳細:**
- Spark Streaming + Kafka統合でリアルタイム処理
- DebeziumのCDCメッセージ形式に対応
- PostgreSQLへの直接接続でマスターデータ参照
- Jackson使用でJSON処理とシリアライゼーション

### App Subscriberの実装（結果書き込み）
- `app-subscriber/`: TypeScript製Kafkaコンシューマーアプリケーション
- KafkaJSを使用したリアルタイムメッセージ処理
- `EventProcessor.ts`: ビジネスロジックとメッセージフィルタリング
- `DatabaseManager.ts`: PostgreSQL接続プール管理

**技術詳細:**
- REQUEST_APPROVED/REQUEST_REJECTEDイベントのみを処理
- DebeziumとSpark両方のメッセージ形式に対応
- コネクションプールによる効率的なDB接続管理
- グレースフルシャットダウンとエラーハンドリング