# タスク

## Docker Composeによる全体環境の構築

### Background:

このプロジェクトは、PostgreSQL, Kafka, Debezium, Spark, MinIOなど、多数のサービスが連携して動作します。これらを個別に管理するのは非常に煩雑です。Docker Composeを利用することで、全てのサービスを1つの設定ファイルで定義し、コマンド一つで起動・停止できる、再現性の高い開発環境を構築します。各サービスが互いに通信するためのネットワーク設定や、データを永続化するためのボリューム設定が重要になります。

### Acceptance Criteria:

- docker-compose.yml ファイルが1つ存在する。
- docker-compose up -d コマンドを実行すると、プロジェクトに必要な全てのコンテナ（PostgreSQL, Kafka, Zookeeper, Debezium, Spark, MinIO）がエラーなく起動する。
- 全てのコンテナは、同一のDockerネットワーク上で互いに名前解決・通信が可能である。
- PostgreSQLとMinIOのデータは、Dockerボリュームに保存され、コンテナを再起動してもデータが消えない。
- デバッグや接続確認のため、PostgreSQL (5432), MinIO (9000, 9001) などの主要なポートがホストマシンに公開されている。

## PostgreSQLの初期設定とテーブル作成

### Background:

プロジェクトが起動した時点で、アプリケーションが動作するために必要なデータベースとテーブルが準備されている必要があります。Dockerの仕組みを使い、PostgreSQLコンテナの初回起動時に初期化SQLスクリプトを自動で実行させます。これにより、手動でテーブルを作成する手間を省き、誰が実行しても同じ状態のデータベースを準備できます。また、Debeziumが変更を検知できるように、論理レプリケーションの設定を有効化しておく必要があります。

### Acceptance Criteria:

- PostgreSQLコンテナの初回起動時に、pochitto_ehon_db データベースが自動で作成される。
- そのデータベース内に user, book, request_event の3つのテーブルが、定義されたスキーマで作成される。
- Debeziumが動作するために、PostgreSQLの設定ファイルで wal_level = logical が設定されている。
- Debeziumが接続するための専用ユーザーが作成され、レプリケーション権限が付与されている。

## Debeziumの設定 (PostgreSQLからKafkaへのCDC)

### Background:

このタスクは、WAPパターンの「Write」で書き込まれたイベントを、後続のシステムに伝達するための起点です。DebeziumのPostgreSQLコネクタを設定し、request_event テーブルへの INSERT 操作を監視させます。Debeziumはデータベースのトランザクションログ(WAL)を直接読み取るため、アプリケーションに負荷をかけることなく、リアルタイムに変更を検知し、Kafkaへイベントとして発行します。

### Acceptance Criteria:

- DebeziumのPostgreSQLコネクタがJSON形式で定義されている。
- PostgreSQLの request_event テーブルに INSERT を実行すると、数秒以内にKafkaの request-events トピックに、対応するJSONメッセージが生成される。
- Kafkaに生成されたメッセージには、INSERTされた行のデータ（event_id, request_id, payloadなど）が正しく含まれている。
- Debeziumコネクタは、KafkaやPostgreSQLが一時的に停止しても、自動で再接続を試みる。

## Sparkアプリケーションの実装 (監査ロジック)

### Background:

プロジェクトの核となる「Audit」ロジックを実装します。このSparkアプリケーションは、Kafkaから申請イベントを継続的に読み込み、定義されたビジネスルール（重複、予算、年齢、理由のチェック）を適用します。検証ロジックを実行するために、SparkはPostgreSQLに接続して現在の状態（過去の申請履歴やユーザー情報）を参照します。検証が完了したら、その結果（承認/却下）を再びKafkaにイベントとして発行します。

### Acceptance Criteria:

- Sparkアプリケーションが、Kafkaの request-events トピックに接続し、event_typeがREQUEST_CREATEDのメッセージを正常に読み込める。
- アプリケーションが、PostgreSQLに接続し、user, book, request_event テーブルから検証に必要なデータを読み取れる。
- 設計書に記載された4つの検証ロジックが実装されている。
- 検証結果に応じて、REQUEST_APPROVED または REQUEST_REJECTED というevent_typeを持つ新しいメッセージが、Kafkaの request-events トピックに書き戻される。
- 書き戻されるメッセージには、元の申請と紐付けるための request_id と user_id が含まれている。
- DB接続失敗時のリトライや、処理不可能なメッセージのハンドリングなど、基本的なエラー処理が実装されている。

## App Subscriberの実装 (KafkaからPostgreSQLへの結果書き込み)

### Background:

オンライン処理のループを閉じるための「Publish」フェーズです。Sparkによって発行された監査結果のイベントを購読し、その最終的な状態をPostgreSQLに記録します。これにより、「この申請は最終的にどうなったか」を簡単にデータベースから確認できるようになります。このアプリケーションは、特定のイベントを購読してDBに書き込むだけの、シンプルな責務を持ちます。

### Acceptance Criteria:

- アプリケーション（Python/Java/Goなどのシンプルなスクリプト）が、Kafkaの request-events トピックに接続できる。
- event_typeがREQUEST_APPROVEDまたはREQUEST_REJECTEDのメッセージのみをフィルタリングして受信する。
- メッセージを受信すると、その内容に基づいてrequest_eventテーブルへのINSERT文を生成し、実行する。
- INSERTされるレコードには、メッセージから取得した正しい event_id, request_id, event_type, payload, user_id, created_at が含まれている。

## KafkaからMinIO/Icebergへのデータ連携設定

### Background:

システムの全てのイベント履歴を、分析や監査のために永続化するデータレイクを構築します。Kafka ConnectのSinkコネクタなどを利用して、Kafkaの request-events トピックを流れる全てのメッセージを、オブジェクトストレージであるMinIO上にIcebergテーブルとして保存します。これにより、オンラインのDBとは独立して、安全かつ安価にデータを長期保管できます。

### Acceptance Criteria:

- KafkaからMinIOへデータを連携するためのコネクタ（Kafka Connect Sinkなど）が設定されている。
- コネクタは、request-events トピックの全てのメッセージを購読する。
- メッセージは、MinIOの特定のバケットにParquet形式のファイルとして書き込まれる。
- request_event_log という名前のIcebergテーブルが作成され、メタデータが正しく管理されている。
- Icebergテーブルは、created_atの日付でパーティショニングされている。
- Kafkaに新しいイベントが発生すると、短時間のうちにIcebergテーブルにそのデータが反映される。

## 環境設定ファイルの作成

### Background:

各サービスが正しく連携するために、環境変数や設定ファイルが必要です。Docker Compose環境でのサービス間通信、認証情報、ポート設定などを適切に管理し、開発者が簡単に環境をセットアップできるようにします。

### Acceptance Criteria:

- .env ファイルが作成され、以下の設定が含まれている：
  - PostgreSQLの接続情報（ホスト、ポート、データベース名、ユーザー、パスワード）
  - Kafkaの接続情報（ブローカーアドレス、トピック名）
  - MinIOの接続情報（エンドポイント、アクセスキー、シークレットキー、バケット名）
  - Debeziumの設定（データベース接続情報、レプリケーション設定）
- config/ ディレクトリが作成され、各サービスの設定ファイルが配置されている：
  - PostgreSQL設定（postgresql.conf, pg_hba.conf）
  - Kafka設定（server.properties）
  - Debezium connector設定（JSON形式）
- 設定ファイルは Docker Compose でボリュームマウントされ、適切に読み込まれる。

## Spark検証ロジックの詳細設計

### Background:

Sparkアプリケーションで実装する4つの検証ロジック（重複チェック、お小遣い上限チェック、対象年齢チェック、申請理由チェック）の具体的な実装方針を決定します。JavaでのSpark Streaming実装として、処理性能とメンテナンス性を両立させます。

### Acceptance Criteria:

- 4つの検証ロジックそれぞれの詳細仕様が決定されている：
  - 重複チェック：SQLクエリ、判定ロジック、エラーメッセージ形式
  - お小遣い上限チェック：月次集計方法、上限値の取得方法
  - 対象年齢チェック：年齢計算ロジック、範囲チェック方法
  - 申請理由チェック：ランダム処理の実装方法
- PostgreSQL接続とKafka連携の実装方針が決定されている。
- エラーハンドリングとリトライ機能の仕様が決定されている。
- Spark Streaming のバッチ処理間隔とパフォーマンス設定が決定されている。

## マスターデータとテストデータの準備

### Background:

システムの動作確認のために、適切なサンプルデータを用意します。ユーザー情報、絵本情報、および動作確認用のリクエストデータを作成し、誰でも簡単にシステムの動作を確認できるようにします。

### Acceptance Criteria:

- seed.sql ファイルが作成され、以下のサンプルデータが含まれている：
  - userテーブル：複数のユーザー（異なる年齢、お小遣い設定）
  - bookテーブル：複数の絵本（異なる価格、対象年齢設定）
- trigger.sql ファイルが作成され、以下のテストケースが含まれている：
  - 正常承認されるリクエスト
  - 重複により却下されるリクエスト
  - お小遣い上限により却下されるリクエスト
  - 対象年齢外により却下されるリクエスト
- README.md が作成され、以下の手順が含まれている：
  - 全サービスを起動する方法 (docker-compose up)
  - seed.sql を実行して初期データを投入する方法
  - trigger.sql を実行してイベントを発生させる方法
  - PostgreSQLの request_event テーブルで最終結果を確認する方法
  - MinIO/Icebergに全てのイベント履歴が記録されていることを確認する方法

## 動作確認用のSQLと手順の準備

### Background:

この複雑なシステムが正しく動作するかを誰でも簡単に確認できるように、明確な手順書と必要なデータを用意します。これには、システムの初期状態を作るためのマスターデータ（ユーザーや絵本）の投入と、全体の処理をトリガーするためのサンプルリクエストの実行方法が含まれます。

### Acceptance Criteria:

- userテーブルとbookテーブルにサンプルデータを投入するための seed.sql ファイルが用意されている。
- 新しい購入リクエストを発生させるための、request_eventテーブルへのサンプルINSERT文が、trigger.sqlファイルまたはREADMEに記載されている。
- 以下の内容を含む、ステップ・バイ・ステップの操作手順書（README.mdなど）が用意されている。
- 全サービスを起動する方法 (docker-compose up)。
- seed.sql を実行して初期データを投入する方法。
- trigger.sql を実行してイベントを発生させる方法。
- PostgreSQLの request_event テーブルで最終結果を確認する方法。
- MinIO/Icebergに全てのイベント履歴が記録されていることを確認する方法（MinIOのWeb UIやS3クライアントなどを使用）。
