-- サンプルデータ投入スクリプト

-- ユーザーデータ
INSERT INTO "user" (id, nick_name, monthly_budget, date_of_birth) VALUES
('aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa', 'たろう', 1000, '2015-04-15'),  -- 8歳
('bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb', 'はなこ', 1500, '2013-08-20'),  -- 10歳
('cccccccc-cccc-cccc-cccc-cccccccccccc', 'じろう', 500, '2017-02-10'),   -- 6歳
('dddddddd-dddd-dddd-dddd-dddddddddddd', 'みどり', 2000, '2011-11-30');  -- 12歳

-- 絵本データ
INSERT INTO book (id, title, target_age_from, target_age_to, price) VALUES
('eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee', 'ぐりとぐら', 3, 6, 400),
('ffffffff-ffff-ffff-ffff-ffffffffffff', 'はらぺこあおむし', 2, 5, 600),
('77777777-7777-7777-7777-777777777777', 'からすのパンやさん', 4, 8, 700),
('88888888-8888-8888-8888-888888888888', 'バムとケロのおかいもの', 5, 10, 800),
('99999999-9999-9999-9999-999999999999', 'モチモチの木', 8, 12, 900),
('aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaab', 'スイミー', 6, 10, 500),
('bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbb1', 'おしいれのぼうけん', 5, 9, 650),
('cccccccc-cccc-cccc-cccc-ccccccccccc1', 'だるまさんが', 1, 4, 300);

-- 初期状態を確認するためのクエリ
SELECT 'Users' as table_name, COUNT(*) as count FROM "user"
UNION ALL
SELECT 'Books' as table_name, COUNT(*) as count FROM book
UNION ALL
SELECT 'Request Events' as table_name, COUNT(*) as count FROM request_event;