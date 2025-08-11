CREATE DATABASE "flink";
-- 切换数据库
\c flink;
-- 启用逻辑复制（需 PostgreSQL 10+）
-- ALTER SYSTEM SET wal_level = logical;
-- 创建专属用户并授权（切换到flink数据库）
CREATE USER flink_user REPLICATION LOGIN PASSWORD 'FlinkPwd013!@';
GRANT CONNECT ON DATABASE flink TO flink_user;
GRANT USAGE ON SCHEMA public TO flink_user;
-- 创建表
CREATE TABLE "public"."users" (
  "id" int4 NOT NULL PRIMARY KEY,
  "name" varchar(255)
);
CREATE TABLE "public"."address" (
  "id" int4 NOT NULL PRIMARY KEY,
  "user_id" int4 NOT NULL,
  "address" varchar(255)
);
-- 授权表的读取权限
GRANT SELECT ON ALL TABLES IN SCHEMA public TO flink_user;
-- 创建发布（Publication）
CREATE PUBLICATION flink_cdc_pub FOR TABLE "public"."users";
-- 新建副本槽
SELECT pg_create_logical_replication_slot('flink_users_slot', 'pgoutput');

-- 测试sql
INSERT INTO "public"."address" VALUES (1, 1, 'flink address');
INSERT INTO "public"."address" VALUES (2, 2, 'admin address');

INSERT INTO "public"."users" VALUES (1, 'flink');
INSERT INTO "public"."users" VALUES (2, 'admin');


