# WAP sample project: ぽちっとえほん

## 概要

イベント駆動型の非同期処理を実装するサンプルプロジェクトです。

ユーザーが起こしたイベント（申請）を起点に、WAP (Write, Audit, Publish) の一連の流れを実装します。

処理フローの基本

1. アプリケーション（SQLクライアント）が PostgreSQL のテーブルにイベントを INSERT します。(Write)
2. Debezium がテーブルの変更ログ(WAL)を検知し、イベントを Kafka に発行します。
3. Spark が Kafka から申請イベントを読み取り、定義されたビジネスロジックに基づいて検証（Audit）し、結果を再び Kafka に発行します。(Publish)
4. App Subscriber が結果を購読し、元のDBに結果を INSERT します。
5. Kafka を流れる全てのイベントは、データ連携パイプラインを通じて MinIO/Iceberg にデータレイクとして永続化されます。

このプロジェクトは docker-compose で完結させ、各コンポーネント（Debezium, Kafka, Spark, MinIO）の設定と連携に焦点を当てます。PostgreSQL に INSERT を実行後、最終的に MinIO/Iceberg にイベントが記録されることで動作を確認します。

## コンセプト: ぽちっとえほん

子どもは欲しい絵本を「ぽちっとえほん」にリクエストします。

サービスはリクエストを受け付け、内部で以下の点を検証し、自動で承認・却下を判断します。

- 今月のお小遣いを上回らないか
- 過去に同じ本を購入していないか
- 申請理由が妥当か

### システム図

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

ただし、App API (B) は実装せず、②のSQLを直接実行することで後続の処理を開始させる。

### データモデル設計

#### request_event テーブル

申請に関する全てのイベントを時系列で記録する不変のテーブル（イベントソーシング）。

```sql
CREATE TABLE request_event (
    event_id UUID PRIMARY KEY,
    request_id UUID NOT NULL,
    event_type VARCHAR(50) NOT NULL,
    payload JSONB,
    user_id UUID NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);
-- インデックス
CREATE INDEX idx_request_event_request_id ON request_event (request_id);
CREATE INDEX idx_request_event_user_id ON request_event (user_id);
```

購入申請の例 (INSERT at ②)

```sql
INSERT INTO request_event (event_id, request_id, event_type, payload, user_id, created_at) VALUES
('11111111-1111-1111-1111-111111111111', 'bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb', 'REQUEST_CREATED',
'{ "book_id": "978-4834000825", "book_title": "ぐりとぐら", "reason": "大きなかすてらが食べたいから" }',
'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa', '2025-09-01T01:16:00Z');
```

承認結果の例 (INSERT at ⑦)

```sql
INSERT INTO request_event (event_id, request_id, event_type, payload, user_id, created_at) VALUES
('22222222-2222-2222-2222-222222222222', 'bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb', 'REQUEST_APPROVED',
'{}', 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa', '2025-09-01T01:16:05Z');
```

却下結果の例 (INSERT at ⑦)

```sql
INSERT INTO request_event (event_id, request_id, event_type, payload, user_id, created_at) VALUES
('33333333-3333-3333-3333-333333333333', 'cccccccc-cccc-cccc-cccc-cccccccccccc', 'REQUEST_REJECTED',
'{ "reason_code": "DUPLICATE_REQUEST", "message": "先週同じ本をリクエストしています。" }',
'dddddddd-dddd-dddd-dddd-dddddddddddd', '2025-09-01T01:17:10Z');
```

#### user テーブル

```sql
CREATE TABLE "user" (
    id UUID PRIMARY KEY,
    nick_name VARCHAR(50) NOT NULL,
    monthly_budget INTEGER NOT NULL,
    date_of_birth DATE NOT NULL
);
```

- id: request_eventテーブルのuser_idと関連付けられます。
- monthly_budget: Sparkが「お小遣い上限チェック」で参照します。
- date_of_birth: Sparkが「対象年齢チェック」で参照します。

#### book テーブル

```
CREATE TABLE book (
    id UUID PRIMARY KEY,
    title VARCHAR(255) NOT NULL,
    target_age_from INTEGER NOT NULL,
    target_age_to INTEGER NOT NULL
);
```

- id: request_eventテーブルのpayload内のbook_idと関連付けられます。
- target_age_from / target_age_to: Sparkが「対象年齢チェック」で参照します。

### Kafka 設計

#### 1. 概要

システム内の全申請イベントを管理するための中央メッセージング基盤として利用します。

#### 2. トピック設計

- トピック名: request-events
- 役割: 申請作成 (REQUEST_CREATED) から検証結果 (REQUEST_APPROVED, REQUEST_REJECTED) まで、全てのイベントを単一トピックで管理します。

#### 3. パーティション設計

- パーティション数: 1
- 理由: サンプルプロジェクトとして構成をシンプルに保つため。

#### 4. メッセージ形式

- 形式: JSON
- 理由: 人間が読みやすく、デバッグが容易なため。

### Spark 設計

#### 1. 概要

Kafkaから申請イベントを受け取り、検証ロジック（Audit）を実行し、結果をKafkaに書き戻す責務を持ちます。

#### 2. 処理フロー

1. 入力: request-eventsトピックから event_typeがREQUEST_CREATEDのイベントを読み込みます。
2. 検証ロジック: 各イベントに対し、以下のチェックを順に実行します。

- 重複チェック: 過去7日以内に同じユーザーから同じ本が承認されていないか。
- お小遣い上限チェック: 今月の承認済み合計額が上限を超えないか。（bookテーブルにpriceカラムが存在する想定）
- 対象年齢チェック: ユーザーの年齢が本の対象年齢範囲内か。
- 申請理由チェック: ランダムに50%の確率で承認とする。

3. 出力:

- 全チェックをパスした場合: REQUEST_APPROVEDイベントを生成。
- いずれかで失敗した場合: REQUEST_REJECTEDイベントを生成し、payloadに理由を含める。
- 生成したイベントをrequest-eventsトピックに書き戻す。

#### 3. エラーハンドリング

- DB接続エラー: 最大5回までExponential Backoffでリトライします。
- 不正メッセージ: 処理不可能なメッセージはREQUEST_REJECTEDとして扱い、payloadに理由を記録します。

#### 4. 状態管理

- Sparkジョブ実行中のメモリ上で状態を管理します。DBから取得したデータはジョブが終了すると破棄されます。

#### 5. 並列処理

- 行いません。単一のスレッドで順次処理します。

### MinIO/Iceberg 設計

#### 1. 概要

Kafkaを流れる全イベントを永続的に保管し、将来的な分析や監査に利用するデータレイクです。

#### 2. スキーマ設計

- 基本方針: PostgreSQLのrequest_eventテーブルのスキーマをそのままコピーします。
- テーブル名: request_event_log
- カラム定義:

|   |   |   |
|---|---|---|
|カラム名|データ型|説明|
|event_id|UUID|イベントのユニークID|
|request_id|UUID|申請全体のユニークID|
|event_type|STRING|イベントの種類|
|payload|STRING (JSON)|イベントの詳細データ|
|user_id|UUID|ユーザーID|
|created_at|TIMESTAMP|イベント発生日時|

#### 3. データ連携

- 方法: Kafka Connectなどを利用し、request-eventsトピックから継続的に読み込みます。
- 書き込み形式: ファイル形式は Parquet を利用します。

#### 4. パーティション設計

- パーティションキー: created_atの日付 (YYYY-MM-DD)
- 理由: 日付ベースのクエリを高速化し、データ管理を容易にするため。

