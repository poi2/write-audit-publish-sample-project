# ぽちっとえほん - 動作確認手順書

## 概要

WAP（Write, Audit, Publish）パターンを実装した絵本購入申請システムの動作確認手順です。

## システム構成

- **PostgreSQL**: 申請イベント保存
- **Debezium**: Change Data Capture (CDC)
- **Kafka**: メッセージング基盤
- **Spark**: 監査処理（Java）
- **App Subscriber**: 結果取得（TypeScript）
- **MinIO**: データレイク（オブジェクトストレージ）

## 動作確認手順

### 1. 環境の起動

```bash
# 既存環境のクリーンアップ
docker-compose down -v

# 全サービスの起動
docker-compose up -d

# サービス状態確認
docker-compose ps
```

### 2. マスターデータの投入

```bash
# ユーザーと本のデータを投入
cat sql/seed.sql | docker-compose exec -T postgres psql -U postgres -d pochitto_ehon_db
```

**投入されるデータ**:
- ユーザー: 4件（たろう、じろう、さぶろう、しろう）
- 本: 8件（ぐりとぐら、はらぺこあおむし、など）

### 3. テストイベントの発行

```bash
# 申請イベントを発行してWAPパイプラインを実行
cat sql/trigger.sql | docker-compose exec -T postgres psql -U postgres -d pochitto_ehon_db
```

**発行されるイベント**:
1. 正常承認（たろう → ぐりとぐら）
2. 年齢制限で却下（じろう → モチモチの木）
3. 正常承認（さぶろう → バムとケロのおかいもの）
4. 追加申請（さぶろう → スイミー）
5. 重複申請（たろう → ぐりとぐら再申請）

### 4. 処理結果の確認

#### 4.1 PostgreSQLでの結果確認

```bash
# 全イベントを時系列で確認
docker-compose exec postgres psql -U postgres -d pochitto_ehon_db -c \
"SELECT event_type, request_id, payload->>'book_title' as book, user_id, created_at FROM request_event ORDER BY created_at;"

# 集計結果の確認
docker-compose exec postgres psql -U postgres -d pochitto_ehon_db -c \
"SELECT event_type, count(*), string_agg(DISTINCT user_id, ', ') as user_ids FROM request_event GROUP BY event_type;"
```

#### 4.2 各サービスのログ確認

```bash
# Sparkの処理ログ
docker-compose logs spark-master | tail -20

# App Subscriberの処理ログ
docker-compose logs app-subscriber | tail -10

# Kafka Connectの状態
docker-compose logs kafka-connect | grep -E "(connector|sink)" | tail -10
```

## 期待される結果

### PostgreSQL最終状態

- **REQUEST_CREATED**: 5件（申請イベント）
- **REQUEST_APPROVED**: 2件（承認結果）
- **REQUEST_REJECTED**: 3件（却下結果）

### 監査ロジック動作確認

1. **正常承認**: 条件を満たす申請は承認される
2. **年齢チェック**: 対象年齢外の本は却下される
3. **重複チェック**: 同じ本の再申請は却下される
4. **予算チェック**: 月額予算を超える場合は却下される

### サービス動作確認

- ✅ PostgreSQL: テーブル作成・データ投入成功
- ✅ Debezium: CDC動作でKafkaにイベント転送
- ✅ Kafka: メッセージ配信基盤として動作
- ✅ Spark: 監査ロジック実行・結果返却
- ✅ App Subscriber: Kafka購読・DB書き込み
- ✅ MinIO: データレイク機能（オブジェクトストレージ）

## トラブルシューティング

### コンテナ起動失敗

```bash
# 個別サービスの状態確認
docker-compose ps

# 特定サービスのログ確認
docker-compose logs [service-name]

# 完全リセット
docker-compose down -v
docker system prune -f
```

### データベース接続エラー

```bash
# PostgreSQL接続確認
docker-compose exec postgres psql -U postgres -l

# テーブル確認
docker-compose exec postgres psql -U postgres -d pochitto_ehon_db -c "\\dt"
```

### Kafka関連エラー

```bash
# Kafkaトピック確認
docker-compose exec kafka kafka-topics --bootstrap-server localhost:9092 --list

# メッセージ確認
docker-compose exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic request-events --from-beginning
```

## 動作確認日

2025年9月10日 - 全サービス正常動作確認済み
