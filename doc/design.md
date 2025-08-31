# WAP sample project

## 概要

Event driven な処理の裏側を実装するサンプルプロジェクトを作りたい。
Event を発行し、WAP (Write, Audit, Publish) の流れを実装する。

App が PostgreSQL の WAL に Change Log を書き込む。
普通に table に書き込むものと、pg_logical_emit_message 経由で書き込むものがある。

WAL を Debezium が読み取り、Kafka に流し込む。
Kafka は MinIO に Apache Iceberg 形式で保存する。（Write の永続化）

Kafka を Spark が読み取り、50% の確率で Audit 成功・失敗を判断して、結果を Kafka に流し込む。
ここでも Kafka は MinIO に Apache Iceberg 形式で保存する。（Publish の永続化）

基本的に docker compose で完結させる。
App は作り込む必要はなく、PostgreSQL に書き込むだけで良い。
Debezium, Kafka, Spark, MinIO, Iceberg の設定がメインになる。
PostgreSQL に書き込んだあと、それらが連動して動き、Write, Publish の結果を MinIO から確認することで動作確認できるようにする。

## 絵本の購入リクエストアプリ: ぽちっとえほん

子どもは欲しい絵本をぽちっとえほんにリクエストします。
サービスはリクエストを受け付け、内部で

- 今月のお小遣いを上回らないか
- 過去に同じ本を購入していないか
- 申請理由が妥当か

を検証して承認・却下を判断します。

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

    A -- ① 購入リクエスト (HTTP) --> B
    B -- ② 申請を記録  (INSERT) --> C
    C -- Debezium (CDC) --> D
    E -- ③ 申請イベントを消費 --> D
    E -- ④ ログを検証<br>(重複/予算チェック) --> C
    E -- ⑤ 検証結果を送信 --> D
    G -- ⑥ 検証結果を購読 --> D
    G -- ⑦ 検証結果を記録 (INSERT) --> C
    D -- データ連携パイプライン --> F
```

ただし、App API は実装せず、② の申請を記録をする SQL を実行すると後続の処理が動くようにする。

### データモデル設計

#### 申請イベント

申請に関する全てのイベントを記録するテーブル（イベントソーシング）。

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

購入の申請の例

```sql
INSERT INTO request_event (event_id, request_id, event_type, payload, user_id, created_at)
VALUES (
    '11111111-1111-1111-1111-111111111111', -- このイベント自身のユニークID
    'bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb', -- 今回の購入申請全体で共通のID
    'REQUEST_CREATED',
    '{
        "book_id": "978-4834000825",
        "book_title": "ぐりとぐら",
        "reason": "大きなかすてらが食べたいから"
    }',
    'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa', -- 申請した子どものユーザーID
    '2025-09-01T01:16:00Z'
);
```

検証の結果、承認の例

```sql
INSERT INTO request_event (event_id, request_id, event_type, payload, user_id, created_at)
VALUES (
    '22222222-2222-2222-2222-222222222222', -- 承認イベントのユニークID
    'bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb', -- ②と同じrequest_id
    'REQUEST_APPROVED',
    '{}', -- 承認時には特にpayloadはない
    'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa', -- ②と同じユーザーID
    '2025-09-01T01:16:05Z' -- 申請より少し後の時刻
);
```

検証結果、却下の例

```sql
INSERT INTO request_event (event_id, request_id, event_type, payload, user_id, created_at)
VALUES (
    '33333333-3333-3333-3333-333333333333',
    'cccccccc-cccc-cccc-cccc-cccccccccccc', -- 別の申請ID
    'REQUEST_REJECTED',
    '{
        "reason_code": "DUPLICATE_REQUEST",
        "message": "先週同じ本をリクエストしています。"
    }',
    'dddddddd-dddd-dddd-dddd-dddddddddddd',
    '2025-09-01T01:17:10Z'
);
```


#### ユーザーテーブル

```sql
CREATE TABLE "user" (
    id UUID PRIMARY KEY,
    nick_name VARCHAR(50) NOT NULL,
    monthly_budget INTEGER NOT NULL,
    date_of_birth DATE NOT NULL
);
```

- id: このIDが、request_eventテーブルのuser_idカラムに外部キーとして関連付けられます。
- monthly_budget: Sparkが「お小遣い上限チェック」を行う際に、このカラムの値を参照します。
- date_of_birth: Sparkが「対象年齢チェック」を行う際に、このカラムから年齢を算出して使用します。

#### ブックテーブル

```sql
CREATE TABLE book (
    id UUID PRIMARY KEY,
    title VARCHAR(255) NOT NULL,
    target_age_from INTEGER NOT NULL,
    target_age_to INTEGER NOT NULL
);
```

- id: このIDが、request_eventテーブルのpayload内にあるbook_idと関連付けられます。
- target_age_from / target_age_to: Sparkが「対象年齢チェック」を行う際に、この2つのカラムの値を参照し、申請者の年齢が範囲内に収まっているかを検証します。

### kafka

1. 概要
    - システム内で発生する全ての申請関連イベントを管理するための中央メッセージング基盤としてKafkaを利用します。
2. トピック設計
    - トピック名: request-events
    - 役割: 申請の作成 (REQUEST_CREATED) から検証結果 (REQUEST_APPROVED, REQUEST_REJECTED) まで、申請ライフサイクルに関する全てのイベントを単一のトピックで管理します。
3. パーティション設計
    - パーティション数: 1
    - 理由: サンプルプロジェクトであるため、高いスループットや並列処理は不要。構成をシンプルに保ち、WAPパターンのコアな流れに集中するため。
4. メッセージ形式
    - 形式: JSON
    - 理由:人間が読み書きしやすく、デバッグが容易。サンプルプロジェクトとして、スキーマ定義（Avroなど）の複雑さを排除するため。

メッセージの例 (payload部分):
申請作成時 (REQUEST_CREATED):

```json
{
    "book_id": "978-4834000825",
    "book_title": "ぐりとぐら",
    "reason": "大きなかすてらが食べたいから"
}
```

申請却下時 (REQUEST_REJECTED):

```json
{
    "reason_code": "DUPLICATE_REQUEST",
    "message": "先週同じ本をリクエストしています。"
}
```

### Spark

1. 概要
    - Kafkaから申請イベントを受け取り、定義された検証ロジック（Audit）を実行して、その結果を再びKafkaに書き戻す責務を持つバッチプロセッサです。
2. 処理フロー
    - 入力: Kafkaのrequest-eventsトピックから、event_typeがREQUEST_CREATEDのイベントのみを読み込む。
    - 検証ロジック: 各イベントに対して、以下の4つのチェックを順番に実行する。
    - 重複チェック: request_eventテーブルを検索し、同じuser_idとbook_idの組み合わせで、過去7日以内にREQUEST_APPROVEDのイベントが存在しないか確認する。
    - お小遣い上限チェック: userテーブルからmonthly_budget（お小遣い上限）を取得する。request_eventテーブルを検索し、今月分のREQUEST_APPROVEDイベントを抽出し、その合計購入額を計算する。（※本の価格は別途bookテーブルにpriceカラムを追加して管理する想定）合計購入額 + 今回の本の価格が上限を超えていないか確認する。
    - 対象年齢チェック:userテーブルのdate_of_birthから現在の年齢を計算する。bookテーブルのtarget_age_fromとtarget_age_toの範囲内に年齢が収まっているか確認する。
    - 申請理由チェック: ランダムに50%の確率で承認とする。
3. 出力:
    - 全てのチェックをパスした場合、event_typeがREQUEST_APPROVEDのイベントを生成する。
    - いずれかのチェックで失敗した場合、その時点で処理を中断し、event_typeがREQUEST_REJECTEDのイベントを生成する。payloadにはreason_codeとmessageを含める。
    - 生成したイベントをKafkaのrequest-eventsトピックに書き戻す。
3. エラーハンドリング
    - DB接続エラー: DBへの接続に失敗した場合、Exponential Backoff（指数関数的に待ち時間を増やしながら）で最大5回リトライする。5回失敗した場合はジョブを異常終了させる。
    - 不正メッセージ: 処理できないメッセージ（例: 必須項目が欠けているJSON）は、ログにエラーを出力し、**REQUEST_REJECTED**として扱う。payloadには「処理不可能なメッセージです」という理由を入れる。
4. 状態管理
    - Sparkジョブのメモリ上で状態を管理する。
    - お小遣いチェックなどでDBから取得したデータは、ジョブが実行されている間だけメモリ上に保持し、ジョブが終了または再起動した場合は破棄される。
5. 並列処理
    - 並列処理は行わない。単一のスレッドで順次処理する。

### MinIO Iceberg

1. 概要
    - Kafkaを流れる全てのイベントデータを永続的に保管し、将来的な分析や監査に利用するためのデータレイクです。バックエンドのオブジェクトストレージとしてMinIOを、テーブルフォーマットとしてIcebergを利用します。
2. スキーマ設計
    - 基本方針: PostgreSQLのrequest_eventテーブルのスキーマをそのままコピーします。
3. データ連携
    - 方法: Kafka Connectや専用のデータ連携パイプライン（例: Flink, Sparkバッチ）を利用し、Kafkaのrequest-eventsトピックからメッセージを継続的に読み込み、Icebergテーブルに書き込みます。
    - 書き込み形式: データを効率的に読み込むため、ファイル形式はParquetを利用します。
4. パーティション設計
    - パーティションキー: created_atの日付 (YYYY-MM-DD)
    - 理由: データを日付ごとに物理的に分割して保存することで、「特定の日付のイベント一覧」のような時間ベースのクエリが非常に高速になります。
    - データ管理（例: 古いデータの削除）が容易になります。


テーブル名: request_event_log

カラム定義:

| カラム名 | データ型 | 説明 |
| :--- | :--- | :--- |
| event_id | UUID | イベントのユニークID |
| request_id | UUID | 申請全体のユニークID |
| event_type | STRING | イベントの種類 |
| payload | STRING (JSON) | イベントの詳細データ |
| user_id | UUID | ユーザーID |
| created_at | TIMESTAMP | イベント発生日時 |
