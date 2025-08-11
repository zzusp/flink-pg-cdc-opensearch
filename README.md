# Flink PostgreSQL CDC to OpenSearch

这是一个使用 Apache Flink 实现从 PostgreSQL 数据库通过 CDC (Change Data Capture) 抓取数据变更并同步到 OpenSearch 的项目。

## 项目架构

本项目主要包括以下组件：

1. **PostgreSQL** - 数据源，通过逻辑复制和 CDC 技术捕获数据变更
2. **Apache Flink** - 流处理引擎，负责数据处理和转换
3. **OpenSearch** - 目标存储，用于存储和检索处理后的数据

## 技术栈

- Apache Flink 1.20.2 (Java 17)
- PostgreSQL 16.9
- OpenSearch 2.19.3
- OpenSearch Dashboards 2.19.3

## 功能特性

- 实时捕获 PostgreSQL 数据变更 (INSERT, UPDATE, DELETE)
- 数据转换和丰富化处理
- 异步查询关联数据
- 将处理后的数据写入 OpenSearch

## 项目结构

```
flink-pg-cdc-opensearch/
├── docker-compose.yaml          # Docker Compose 配置文件
├── flink-job/                   # Flink 作业源码
│   ├── build.gradle             # Gradle 构建配置
│   └── src/
│       └── main/java/
│           └── com.zzusp.flink/
│               ├── PgCdcJob.java              # Flink CDC 主作业
│               └── CustomRestClientFactory.java # OpenSearch 客户端配置
├── postgres/                    # PostgreSQL 配置
│   └── conf/
│       └── postgresql.conf      # PostgreSQL 配置文件
├── opensearch/                  # OpenSearch 数据存储目录
├── table.sql                    # 数据库表结构和测试数据
└── README.md
```

## 快速开始

### 环境要求

- Docker 和 Docker Compose

### 部署步骤

1. 克隆项目到本地
2. 进入项目目录
3. 执行以下命令启动所有服务：

```bash
# 创建 Docker 网络
docker network create flink-net

# 启动所有服务
docker-compose up -d
```

### 项目初始化

首次运行时，需要初始化数据库表结构和测试数据：

```bash
# 连接到 PostgreSQL 容器并执行初始化脚本
docker cp ./table.sql postgres:/table.sql
docker exec -it postgres psql -U postgres -d postgres -f /table.sql
```

这将创建所需的表结构、用户权限、发布和复制槽。

## 数据流说明

1. PostgreSQL 通过逻辑复制捕获 `users` 表的数据变更
2. Flink CDC 连接器读取变更数据
3. Flink 作业通过异步 IO 查询关联的 `address` 表数据
4. 数据经过转换处理后写入 OpenSearch
5. 可通过 OpenSearch Dashboards 进行数据可视化

## 配置说明

### PostgreSQL 配置

PostgreSQL 已配置为支持逻辑复制：

- 数据库: `flink`
- 用户名: `flink_user`
- 密码: `FlinkPwd013!@`
- 复制槽: `flink_users_slot`
- 发布: `flink_cdc_pub`
- `wal_level = logical`

### OpenSearch 配置

- 用户名: `admin`
- 密码: `HiQsquare013:!`
- 地址: `https://localhost:9200`

### Flink 作业配置

- JobManager 端口: 8081
- 并行度: 2
- Checkpoint 间隔: 5000ms

## 使用方法

1. 启动服务后，访问 Flink Web UI: http://localhost:8081
2. 访问 OpenSearch Dashboards: http://localhost:5601
3. 在 PostgreSQL 中执行 DML 操作观察数据同步:

```sql
-- 插入新用户
INSERT INTO users VALUES (3, 'newuser');

-- 更新用户信息
UPDATE users SET name = 'updateduser' WHERE id = 1;

-- 删除用户
DELETE FROM users WHERE id = 2;
```

### 编译 Flink 作业

```bash
cd flink-job
gradle clean shadowJar
```

生成的 JAR 文件将位于 `build/libs/` 目录中。

### 查看日志

```bash
# 查看 Flink JobManager 日志
docker logs flink-pg-cdc-opensearch-jobmanager-1

# 查看 Flink TaskManager 日志
docker logs flink-pg-cdc-opensearch-taskmanager-1

# 查看 PostgreSQL 日志
docker logs postgres

# 查看 OpenSearch 日志
docker logs opensearch
```

### 重新部署

```bash
# 停止服务
docker-compose down

# 重新构建并启动
docker-compose up -d --build
```

## 开发指南

### 核心组件说明

#### PgCdcJob.java

这是 Flink CDC 作业的主类，包含以下主要功能：

1. 使用 Flink CDC 连接器从 PostgreSQL 捕获数据变更
2. 通过异步 IO 查询关联的地址信息
3. 将处理后的数据写入 OpenSearch

#### CustomRestClientFactory.java

自定义的 OpenSearch REST 客户端工厂，用于配置 SSL 和认证信息。

### 数据处理流程

1. **数据捕获**: Flink CDC 通过 Debezium 连接 PostgreSQL，监听 `users` 表的变更
2. **数据丰富**: 使用 `AsyncDataStream` 异步查询 `address` 表获取关联信息
3. **数据转换**: 将原始 CDC 数据转换为适合 OpenSearch 存储的格式
4. **数据写入**: 通过 OpenSearch Sink 将数据写入 OpenSearch

## 注意事项

1. 首次启动可能需要几分钟时间初始化所有服务
2. OpenSearch 和 PostgreSQL 的数据会持久化存储在本地卷中
3. 如果需要重新初始化数据，可以删除对应的 volume:
   ```bash
   docker-compose down -v
   ```
4. 生产环境中请修改默认密码

## 故障排除

### Flink 作业无法连接 PostgreSQL

检查 PostgreSQL 是否正确配置了逻辑复制:

1. 确认 `postgresql.conf` 中 `wal_level = logical`
2. 确认 `flink_user` 用户已授权 replication 权限
3. 检查复制槽是否已创建

### 数据未同步到 OpenSearch

1. 检查 Flink 作业是否正常运行
2. 查看日志确认是否有错误信息
3. 验证 OpenSearch 连接配置是否正确

### 性能调优

1. 调整 Flink 并行度以匹配硬件资源
2. 根据数据量调整 checkpoint 间隔
3. 优化 OpenSearch 索引配置