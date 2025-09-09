# WAP Sample Project: ぽちっとえほん

イベント駆動型の非同期処理を実装するサンプルプロジェクトです。

子どもが欲しい絵本をリクエストし、システムが自動で承認・却下を判断する「ぽちっとえほん」システムを通じて、WAP (Write, Audit, Publish) パターンを学習できます。

## アーキテクチャ

```mermaid
graph TD
    subgraph "ユーザー"
        A[子ども]
    end
    subgraph "オンライン処理"
        B[App API]
        C[(DB: 申請イベント PostgreSQL)]
        D[メッセージキュー Kafka]
        E[監査プロセッサ Spark]
        G[App Subscriber]
    end
    subgraph "分析基盤"
        F[データレイク MinIO/Iceberg]
    end
    A -- "① 購入リクエスト (HTTP)" --> B
    B -- "② 申請を記録 (INSERT)" --> C
    C -- "Debezium (CDC)" --> D
    E -- "③ 申請イベントを消費" --> D
    E -- "④ ログを検証<br>(重複/予算チェック)" --> C
    E -- "⑤ 検証結果を送信" --> D
    G -- "⑥ 検証結果を購読" --> D
    G -- "⑦ 検証結果を記録 (INSERT)" --> C
    D -- "データ連携パイプライン" --> F
```

## 技術スタック

- **Database**: PostgreSQL 15 (論理レプリケーション有効)
- **Message Queue**: Apache Kafka 7.4.0 + Zookeeper
- **CDC**: Debezium 2.4 (PostgreSQL Connector)
- **Stream Processing**: Apache Spark 3.5 (Java実装)
- **Data Pipeline**: Kafka Connect + S3 Sink Connector
- **Object Storage**: MinIO (S3互換)
- **App Subscriber**: TypeScript + KafkaJS
- **Containerization**: Docker Compose

## 前提条件

- Docker 20.10以上
- Docker Compose 2.0以上
- curl (動作確認用)
- jq (JSON表示用、オプション)

## 起動手順

### 1. 全サービスの起動

```bash
# リポジトリをクローン
git clone <repository-url>
cd write-audit-publish-sample-project

# 全サービスを起動
docker-compose up -d

# 起動状況を確認
docker-compose ps
```

### 2. 初期データの投入

```bash
# PostgreSQLにサンプルデータを投入
docker-compose exec postgres psql -U postgres -d pochitto_ehon_db -f /docker-entrypoint-initdb.d/../../sql/seed.sql

# または
psql -h localhost -p 5432 -U postgres -d pochitto_ehon_db -f sql/seed.sql
```

### 3. Kafka Connectの設定

```bash
# Debezium と S3 Sink Connector の設定
./scripts/setup-kafka-connectors.sh

# コネクタの状態確認
curl -s http://localhost:8083/connectors | jq .
```

### 4. 動作確認用イベントの発生

```bash
# テストリクエストの実行
docker-compose exec postgres psql -U postgres -d pochitto_ehon_db -f /docker-entrypoint-initdb.d/../../sql/trigger.sql

# または
psql -h localhost -p 5432 -U postgres -d pochitto_ehon_db -f sql/trigger.sql
```

## 動作確認

### 1. PostgreSQLでの結果確認

```bash
# PostgreSQLに接続
docker-compose exec postgres psql -U postgres -d pochitto_ehon_db

# または
psql -h localhost -p 5432 -U postgres -d pochitto_ehon_db
```

```sql
-- 全イベントの確認
SELECT event_type, COUNT(*) as count 
FROM request_event 
GROUP BY event_type 
ORDER BY event_type;

-- 詳細なイベント履歴
SELECT 
    event_id,
    request_id,
    event_type,
    payload,
    user_id,
    created_at
FROM request_event 
ORDER BY created_at;

-- ユーザー別の申請状況
SELECT 
    u.nick_name,
    COUNT(CASE WHEN re.event_type = 'REQUEST_CREATED' THEN 1 END) as requests,
    COUNT(CASE WHEN re.event_type = 'REQUEST_APPROVED' THEN 1 END) as approved,
    COUNT(CASE WHEN re.event_type = 'REQUEST_REJECTED' THEN 1 END) as rejected
FROM "user" u
LEFT JOIN request_event re ON u.id = re.user_id
GROUP BY u.id, u.nick_name
ORDER BY u.nick_name;
```

### 2. Kafkaトピックの確認

```bash
# Kafkaトピック一覧
docker-compose exec kafka kafka-topics --bootstrap-server localhost:9092 --list

# request-eventsトピックのメッセージ確認
docker-compose exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic request-events --from-beginning
```

### 3. MinIOでのデータレイク確認

MinIO Web UIにアクセス: http://localhost:9001
- ユーザー名: `minioadmin`
- パスワード: `minioadmin`

`data-lake` バケット内に以下の形式でファイルが保存されているか確認：
```
data-lake/
├── YYYY/
│   ├── MM/
│   │   ├── dd/
│   │   │   ├── HH/
│   │   │   │   └── request-events+0+0000000000.parquet
```

### 4. Spark処理の確認

```bash
# Spark Master Web UI
http://localhost:8080

# Sparkログの確認
docker-compose logs spark-master
docker-compose logs spark-worker
```

### 5. サービスの健全性確認

```bash
# 各サービスの状態確認
curl -s http://localhost:8083/connectors/postgres-connector/status | jq .
curl -s http://localhost:8083/connectors/s3-sink-connector/status | jq .

# App Subscriberのログ確認
docker-compose logs app-subscriber
```

## テストケース

### 実装されているテストシナリオ

1. **正常承認**: たろう(8歳) → ぐりとぐら(400円) → 承認
2. **年齢不適合**: じろう(6歳) → モチモチの木(8-12歳対象) → 却下
3. **予算超過**: はなこ(予算1500円) → 1つ目承認後、2つ目で予算超過 → 却下
4. **重複リクエスト**: たろう → 同じ本を7日以内に再リクエスト → 却下

### 監査ロジック

1. **重複チェック**: 過去7日以内に同じユーザーから同じ本が承認されていないか
2. **お小遣い上限チェック**: 今月の承認済み合計額が上限を超えないか
3. **対象年齢チェック**: ユーザーの年齢が本の対象年齢範囲内か
4. **申請理由チェック**: ランダムに50%の確率で承認

## トラブルシューティング

### サービスが起動しない場合

```bash
# ログの確認
docker-compose logs [service-name]

# 全サービスの停止と再起動
docker-compose down
docker-compose up -d
```

### Debeziumが動作しない場合

```bash
# PostgreSQLの論理レプリケーション設定確認
docker-compose exec postgres psql -U postgres -d pochitto_ehon_db -c "SHOW wal_level;"

# レプリケーションスロットの確認
docker-compose exec postgres psql -U postgres -d pochitto_ehon_db -c "SELECT * FROM pg_replication_slots;"
```

### Kafkaメッセージが流れない場合

```bash
# Kafkaトピックの作成状況確認
docker-compose exec kafka kafka-topics --bootstrap-server localhost:9092 --describe --topic request-events

# Debeziumコネクタの再起動
curl -X POST http://localhost:8083/connectors/postgres-connector/restart
```

## 停止手順

```bash
# 全サービスの停止
docker-compose down

# データも含めて完全に削除する場合
docker-compose down -v
docker system prune
```

## ディレクトリ構成

```
.
├── README.md                          # このファイル
├── docker-compose.yml                 # Docker Compose設定
├── .env                               # 環境変数
├── change_log.md                      # 変更履歴
├── config/                            # 設定ファイル
│   ├── postgres/                      # PostgreSQL設定
│   ├── debezium/                      # Debeziumコネクタ設定
│   └── kafka-connect/                 # Kafka Connect設定
├── sql/                               # SQLスクリプト
│   ├── init/                          # 初期化SQL
│   ├── seed.sql                       # サンプルデータ
│   └── trigger.sql                    # テストデータ
├── scripts/                           # セットアップスクリプト
├── spark-app/                         # Spark監査アプリケーション
│   ├── src/main/java/                 # Javaソースコード
│   ├── pom.xml                        # Maven設定
│   └── Dockerfile                     # Docker設定
├── app-subscriber/                    # TypeScript Subscriber
│   ├── src/                           # TypeScriptソースコード
│   ├── package.json                   # npm設定
│   ├── tsconfig.json                  # TypeScript設定
│   └── Dockerfile                     # Docker設定
└── doc/                               # 設計ドキュメント
    ├── design.md                      # システム設計書
    └── task.md                        # タスク一覧
```

## 開発・カスタマイズ

### 新しい監査ロジックの追加

1. `spark-app/src/main/java/com/pochitto/audit/service/AuditService.java` を編集
2. 新しい検証メソッドを追加
3. `processRequest` メソッド内で新しい検証を呼び出し

### 新しいイベントタイプの追加

1. データモデル (`RequestEvent.java`, `RequestEvent.ts`) を更新
2. Spark処理ロジックを更新
3. App Subscriberのフィルタリングロジックを更新

## ライセンス

MIT License