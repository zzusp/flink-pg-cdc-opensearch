-- 启用逻辑复制（需 PostgreSQL 10+）
ALTER SYSTEM SET wal_level = logical;
GRANT ALL PRIVILEGES ON DATABASE postgres TO flink_user;
GRANT CREATE ON DATABASE postgres TO flink_user;
-- 创建专属用户并授权
CREATE USER flink_user REPLICATION LOGIN PASSWORD 'FlinkPwd013!@';
GRANT SELECT ON ALL TABLES IN SCHEMA public TO flink_user;
-- 创建表
CREATE TABLE "public"."users" (
  "id" int4 NOT NULL PRIMARY KEY,
  "name" varchar(255)
);
-- 创建发布（Publication）
CREATE PUBLICATION flink_publication FOR ALL TABLES; -- 或指定表
-- CREATE PUBLICATION flink_publication FOR TABLE users;

-- 新建副本槽
SELECT pg_create_logical_replication_slot('flink_users_slot', 'pgoutput');
