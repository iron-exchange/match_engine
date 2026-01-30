# PostgreSQL-Only Matching Engine (Go)

高质量、无外部依赖的撮合引擎示例：
- 核心依赖 PostgreSQL（NOTIFY/LISTEN + advisory lock + 行锁）。
- 无 Redis/MQ/定时器；订单入库即触发撮合。
- 多副本可并发运行，symbol 级互斥。
- 增加 LISTEN 心跳与低频兜底轻拉，防止 NOTIFY 偶发丢失。

## 目录结构

- `matcher/`：撮合守护进程入口与业务代码（config、service、main）。
- `load/`：压测/造数工具，批量插入买/卖订单。
- `sql/`：数据库相关文件
  - `schema.sql`：表/触发器/存储过程
  - `docker-compose.yml`：一键启动 PostgreSQL（默认 5432:5432，用户/密码 postgres/postgres，库 matching_engine）
  - `Dockerfile`：构建数据库镜像的示例（可选）
- `go.mod`：Go 模块声明和依赖。

## 快速开始

1) 准备数据库
```bash
# 方式 A：本机已有 PostgreSQL
psql -d matching_engine -f sql/schema.sql
# 如未创建库： createdb matching_engine

# 方式 B：docker-compose 快速起库
cd sql
docker-compose up -d
# 默认 DSN: postgres://postgres:postgres@localhost:5432/matching_engine?sslmode=disable
```

2) 运行撮合进程（可多副本）
```bash
export PG_DSN="postgres://postgres:postgres@localhost:5432/matching_engine?sslmode=disable"
go run ./matcher
```

3) 插入订单触发撮合（示例）
```sql
INSERT INTO orders(symbol, side, price, quantity, remaining) VALUES ('BTC-USDT','buy',30000,1,1);
INSERT INTO orders(symbol, side, price, quantity, remaining) VALUES ('BTC-USDT','sell',29900,1,1);
-- 成交事件通过 match_events NOTIFY 广播
```

4) 批量造单压测
```bash
export PG_DSN="postgres://postgres:postgres@localhost:5432/matching_engine?sslmode=disable"
go run ./load -n 1000 -buy       # 1000 买单
go run ./load -n 1000 -buy=false # 1000 卖单
```

## 核心原理

- **唤醒**：`trg_notify_new_order` 在新订单插入后 `NOTIFY match_new_order`，无轮询/定时器。
- **并发安全**：`fn_match_symbol` 以 `pg_try_advisory_lock(hash(symbol))` 做 symbol 级互斥，内部用 `FOR UPDATE SKIP LOCKED` 选最佳买/卖，避免阻塞和竞争。
- **撮合**：价优时间优，逐笔撮合，更新 remaining/status，写入 `trades`，并记录事件。
- **广播**：撮合中通过 `pg_notify('match_events', json)` 发成交事件，便于推送/风控/账务。
- **故障兜底**：matcher 内有 LISTEN 连接心跳；若 NOTIFY 偶发丢失，低频兜底轻拉（默认 5s 扫描少量 symbol）调用 `fn_match_symbol`，幂等且负载小。

## 配置与调优

- `PG_DSN`：连接串环境变量，未设则使用代码内默认值。
- `batchSize`（matcher 内）可调：单次调用处理的最大撮合笔数，默认 200。
- 索引建议：
  - `CREATE INDEX ON orders(symbol, side, price DESC, created_at);`
  - `CREATE INDEX ON orders(symbol, side, price ASC, created_at);`
- 性能/持久性权衡：可视情况设置 `synchronous_commit=off` 获取更高吞吐（有轻微持久性风险）。

## 事件消费示例

- `match_events` 频道携带 JSON payload，可在 matcher 中扩展路由到 WebSocket、Kafka（如将来允许外部 MQ）、或直接调用风控/清结算服务。

## 开发与测试

- 依赖：Go 1.21+，PostgreSQL 14+。
- 整洁性：已按 `go fmt`；代码内含注释说明关键点。
- 验证：
  - `go run ./cmd/matcher` 监听；
  - `go run ./cmd/load -n 100 -buy` / `-buy=false` 造单；
  - 观察 matcher 日志与 `orders`/`trades` 状态。
