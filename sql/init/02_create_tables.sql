-- テーブル作成スクリプト

-- userテーブル
CREATE TABLE "user" (
    id UUID PRIMARY KEY,
    nick_name VARCHAR(50) NOT NULL,
    monthly_budget INTEGER NOT NULL,
    date_of_birth DATE NOT NULL
);

-- bookテーブル
CREATE TABLE book (
    id UUID PRIMARY KEY,
    title VARCHAR(255) NOT NULL,
    target_age_from INTEGER NOT NULL,
    target_age_to INTEGER NOT NULL,
    price INTEGER NOT NULL
);

-- request_eventテーブル
CREATE TABLE request_event (
    event_id UUID PRIMARY KEY,
    request_id UUID NOT NULL,
    event_type VARCHAR(50) NOT NULL,
    payload JSONB,
    user_id UUID NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);

-- インデックス作成
CREATE INDEX idx_request_event_request_id ON request_event (request_id);
CREATE INDEX idx_request_event_user_id ON request_event (user_id);
CREATE INDEX idx_request_event_type ON request_event (event_type);
CREATE INDEX idx_request_event_created_at ON request_event (created_at);

-- Debeziumユーザーに権限付与
GRANT SELECT ON ALL TABLES IN SCHEMA public TO debezium;
GRANT INSERT, UPDATE, DELETE ON request_event TO debezium;