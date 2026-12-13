-- ============================================================
-- 本地 Docker 环境版本（由原版 flink-user_behavior.sql 改造，本地仅保留本文件）
-- 改动点：
--   1. 连接地址改为容器网络地址：kafka:29092 / elasticsearch:9200 / mysql:3306
--   2. MySQL 驱动类改为 com.mysql.cj.jdbc.Driver（mysql-connector 8.x）
--   3. 结果表保持原文档的 upsert 无主键写法：Flink 1.10 的 Blink planner 不支持 DDL 主键
--      （报 Primary key and unique key are not supported yet），因此 ES 侧无法按类目去重，
--      多次更新会追加多条文档，这是 1.10 的已知限制
--   4. 开启 state TTL，避免无界聚合状态无限增长
--   5. lookup 缓存上限 5000 -> 10000（维表共 5009 行）
--   6. 三个结果表都增加常量列 event_time，作为 Kibana 的 timeFieldName。
--      原始数据没有时间字段，若结果表不写 event_time，Kibana 的时间过滤会把数据全部滤掉，
--      图表显示 "No results found"。event_time 取常量是为了被 ES 动态映射成 date 类型。
-- ============================================================

-- 空闲状态 1 小时后清理
SET 'table.exec.state.ttl' = '1h';

-- 创建 kafka 表, 读取 kafka 数据
CREATE TABLE user_behavior (
    user_id BIGINT,
    item_id BIGINT,
    category_id BIGINT,
    behavior STRING,
    ts TIMESTAMP(3),
    proctime AS PROCTIME(),
    WATERMARK FOR ts AS ts - INTERVAL '5' SECOND
) WITH (
    'connector.type' = 'kafka',
    'connector.version' = 'universal',
    'connector.topic' = 'user_behavior',
    'connector.startup-mode' = 'earliest-offset',
    'connector.properties.bootstrap.servers' = 'kafka:29092',
    'format.type' = 'json'
);

-- 每小时的成交量
CREATE TABLE buy_cnt_per_hour (
    hour_of_day BIGINT,
    buy_cnt BIGINT,
    event_time STRING
) WITH (
    'connector.type' = 'elasticsearch',
    'connector.version' = '7',
    'connector.hosts' = 'http://elasticsearch:9200',
    'connector.index' = 'buy_cnt_per_hour',
    'connector.document-type' = 'user_behavior',
    'connector.bulk-flush.max-actions' = '1',
    'update-mode' = 'append',
    'format.type' = 'json'
);

-- 统计每小时的成交量
INSERT INTO buy_cnt_per_hour
SELECT HOUR(TUMBLE_START(ts, INTERVAL '1' HOUR)), COUNT(*), '2017-01-01T00:00:00.000Z'
FROM user_behavior
WHERE behavior = 'buy'
GROUP BY TUMBLE(ts, INTERVAL '1' HOUR);

-- 存放每10分钟累计独立用户数
CREATE TABLE cumulative_uv (
    time_str STRING,
    uv BIGINT,
    event_time STRING
) WITH (
    'connector.type' = 'elasticsearch',
    'connector.version' = '7',
    'connector.hosts' = 'http://elasticsearch:9200',
    'connector.index' = 'cumulative_uv',
    'connector.document-type' = 'user_behavior',
    'update-mode' = 'upsert',
    'format.type' = 'json'
);

-- 累计独立用户数统计视图
CREATE VIEW uv_per_10min AS
SELECT
  MAX(SUBSTR(DATE_FORMAT(ts, 'HH:mm'),1,4) || '0') OVER w AS time_str,
  COUNT(DISTINCT user_id) OVER w AS uv
FROM user_behavior
WINDOW w AS (ORDER BY proctime ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW);

-- 统计每10分钟的累计独立用户数
INSERT INTO cumulative_uv
SELECT time_str, MAX(uv), '2017-01-01T00:00:00.000Z'
FROM uv_per_10min
GROUP BY time_str;

-- 创建商品类目维表
CREATE TABLE category_dim (
    sub_category_id BIGINT,
    parent_category_name STRING
) WITH (
    'connector.type' = 'jdbc',
    'connector.url' = 'jdbc:mysql://mysql:3306/flink?useSSL=false&serverTimezone=Asia/Shanghai',
    'connector.table' = 'category',
    'connector.driver' = 'com.mysql.cj.jdbc.Driver',
    'connector.username' = 'root',
    'connector.password' = 'root',
    'connector.lookup.cache.max-rows' = '10000',
    'connector.lookup.cache.ttl' = '10min'
);

-- 存放商品类目排行表
CREATE TABLE top_category (
    category_name STRING,
    buy_cnt BIGINT,
    event_time STRING
) WITH (
    'connector.type' = 'elasticsearch',
    'connector.version' = '7',
    'connector.hosts' = 'http://elasticsearch:9200',
    'connector.index' = 'top_category',
    'connector.document-type' = 'user_behavior',
    'update-mode' = 'upsert',
    'format.type' = 'json'
);

-- 商品类目销量视图
CREATE VIEW rich_user_behavior AS
SELECT U.user_id, U.item_id, U.behavior, C.parent_category_name as category_name
FROM user_behavior AS U LEFT JOIN category_dim FOR SYSTEM_TIME AS OF U.proctime AS C
ON U.category_id = C.sub_category_id;

-- 统计商品类目销量排行
INSERT INTO top_category
SELECT category_name, COUNT(*) buy_cnt, '2017-01-01T00:00:00.000Z' event_time
FROM rich_user_behavior
WHERE behavior = 'buy'
GROUP BY category_name;
