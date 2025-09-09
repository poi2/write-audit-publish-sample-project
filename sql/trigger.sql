-- 動作確認用リクエストイベント発生スクリプト

-- 1. 正常承認されるリクエスト（たろう、8歳、予算1000円、ぐりとぐら400円）
INSERT INTO request_event (event_id, request_id, event_type, payload, user_id, created_at) VALUES
('11111111-1111-1111-1111-111111111111', '11111111-0001-0001-0001-000000000001', 'REQUEST_CREATED',
'{"book_id": "eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee", "book_title": "ぐりとぐら", "reason": "大きなかすてらが食べたいから"}',
'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa', NOW());

-- 少し待機してから次のリクエスト
SELECT pg_sleep(2);

-- 2. 対象年齢外により却下されるリクエスト（じろう、6歳、モチモチの木は8-12歳対象）
INSERT INTO request_event (event_id, request_id, event_type, payload, user_id, created_at) VALUES
('22222222-2222-2222-2222-222222222222', '22222222-0002-0002-0002-000000000002', 'REQUEST_CREATED',
'{"book_id": "99999999-9999-9999-9999-999999999999", "book_title": "モチモチの木", "reason": "かっこいい絵が見たいから"}',
'cccccccc-cccc-cccc-cccc-cccccccccccc', NOW());

-- 少し待機してから次のリクエスト
SELECT pg_sleep(2);

-- 3. 予算超過により却下されるリクエスト（はなこ、予算1500円、バムとケロ800円 + スイミー500円 = 1300円）
-- まず最初の本を承認させる
INSERT INTO request_event (event_id, request_id, event_type, payload, user_id, created_at) VALUES
('33333333-3333-3333-3333-333333333333', '33333333-0003-0003-0003-000000000003', 'REQUEST_CREATED',
'{"book_id": "88888888-8888-8888-8888-888888888888", "book_title": "バムとケロのおかいもの", "reason": "バムとケロが好きだから"}',
'bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb', NOW());

-- 承認結果を手動で挿入（本来はSparkが処理）
INSERT INTO request_event (event_id, request_id, event_type, payload, user_id, created_at) VALUES
('33333333-3333-3333-3333-333333333334', '33333333-0003-0003-0003-000000000003', 'REQUEST_APPROVED',
'{}',
'bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb', NOW());

-- 少し待機してから予算超過のリクエスト
SELECT pg_sleep(2);

INSERT INTO request_event (event_id, request_id, event_type, payload, user_id, created_at) VALUES
('44444444-4444-4444-4444-444444444444', '44444444-0004-0004-0004-000000000004', 'REQUEST_CREATED',
'{"book_id": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaab", "book_title": "スイミー", "reason": "海の生き物が好きだから"}',
'bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb', NOW());

-- 少し待機してから次のリクエスト
SELECT pg_sleep(2);

-- 4. 重複により却下されるリクエスト（たろうが同じ本をもう一度リクエスト）
-- 最初のリクエストの承認結果を手動で挿入
INSERT INTO request_event (event_id, request_id, event_type, payload, user_id, created_at) VALUES
('11111111-1111-1111-1111-111111111112', '11111111-0001-0001-0001-000000000001', 'REQUEST_APPROVED',
'{}',
'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa', NOW());

-- 少し待機してから重複リクエスト
SELECT pg_sleep(2);

INSERT INTO request_event (event_id, request_id, event_type, payload, user_id, created_at) VALUES
('55555555-5555-5555-5555-555555555555', '55555555-0005-0005-0005-000000000005', 'REQUEST_CREATED',
'{"book_id": "eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee", "book_title": "ぐりとぐら", "reason": "もう一度読みたいから"}',
'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa', NOW());

-- 結果確認用クエリ
SELECT 
    event_type,
    COUNT(*) as count,
    STRING_AGG(DISTINCT user_id::text, ', ') as user_ids
FROM request_event 
GROUP BY event_type 
ORDER BY event_type;