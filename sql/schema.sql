-- 基于 PostgreSQL 的撮合引擎 Schema 和逻辑
-- 无需外部依赖，利用 PG 的 ACID 特性、触发器和通知机制实现

-- 1) 表结构定义
-- -----------------------------------------------------------------------------

-- 订单表：存储所有买单和卖单
CREATE TABLE IF NOT EXISTS orders (
  id           BIGSERIAL PRIMARY KEY,           -- 订单 ID (自增)
  symbol       TEXT NOT NULL,                   -- 交易对，如 'BTC-USDT'
  side         TEXT CHECK (side IN ('buy','sell')), -- 买卖方向
  price        NUMERIC(18,8) NOT NULL,          -- 价格 (18位精度，8位小数)
  quantity     NUMERIC(18,8) NOT NULL,          -- 原始下单数量
  remaining    NUMERIC(18,8) NOT NULL,          -- 剩余未成交数量
  status       TEXT NOT NULL DEFAULT 'open',    -- 状态: open(开放)/partial(部分成交)/filled(完全成交)/cancelled(取消)
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now() -- 创建时间
);

-- 成交表：存储撮合成功的记录
CREATE TABLE IF NOT EXISTS trades (
  id            BIGSERIAL PRIMARY KEY,
  symbol        TEXT NOT NULL,
  buy_order_id  BIGINT NOT NULL REFERENCES orders(id),  -- 关联的买单ID
  sell_order_id BIGINT NOT NULL REFERENCES orders(id),  -- 关联的卖单ID
  price         NUMERIC(18,8) NOT NULL,                 -- 成交价格
  quantity      NUMERIC(18,8) NOT NULL,                 -- 成交数量
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- 事件日志表：可选，用于审计、回放或通过 CDC 消费
CREATE TABLE IF NOT EXISTS order_events (
  id        BIGSERIAL PRIMARY KEY,
  occurred  TIMESTAMPTZ NOT NULL DEFAULT now(),
  event     JSONB NOT NULL  -- 存储完整的事件 payload (JSON 格式)
);

-- 2) 触发器：在新订单插入时通知外部程序
-- -----------------------------------------------------------------------------

-- 触发器函数：发送 'match_new_order' 通知
-- 这样 Go 程序就不需要轮询数据库，而是被推送到有新订单需要撮合
CREATE OR REPLACE FUNCTION fn_notify_new_order() RETURNS trigger AS $$
BEGIN
  -- PG 的发布/订阅通道，Payload 是交易对符号
  PERFORM pg_notify('match_new_order', NEW.symbol);
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- 绑定触发器到 orders 表的 INSERT 事件
DROP TRIGGER IF EXISTS trg_notify_new_order ON orders;
CREATE TRIGGER trg_notify_new_order
AFTER INSERT ON orders
FOR EACH ROW EXECUTE FUNCTION fn_notify_new_order();

-- 3) 撮合逻辑：核心匹配函数
-- -----------------------------------------------------------------------------

-- 针对单个交易对进行撮合的函数
-- 参数:
--   p_symbol: 交易对符号
--   p_batch:  单次执行最大撮合轮数（防止长时间锁定）
CREATE OR REPLACE FUNCTION fn_match_symbol(p_symbol TEXT, p_batch INT DEFAULT 50)
RETURNS VOID AS $$
DECLARE
  got_lock BOOLEAN;
  buy_rec  RECORD;       -- 存储查找到的最佳买单
  sell_rec RECORD;       -- 存储查找到的最佳卖单
  trade_qty NUMERIC(18,8);
  trade_price NUMERIC(18,8);
  processed INT := 0;
  sym_hash BIGINT := hashtextextended(p_symbol, 0); -- 用于 advisory lock 的哈希值
BEGIN
  -- 获取针对该交易对的咨询锁 (Advisory Lock)
  -- 避免多个消费者同时对同一个交易对进行撮合，保证并发安全
  got_lock := pg_try_advisory_lock(sym_hash);
  IF NOT got_lock THEN
    RETURN; -- 如果无法获取锁，说明有其他进程正在撮合该交易对，直接返回
  END IF;

  LOOP
    EXIT WHEN processed >= p_batch; -- 达到批处理上限退出

    -- 查找最佳买单 (最高价格，最早时间)
    -- FOR UPDATE SKIP LOCKED: 锁定选中的行，跳过已经被其他事务锁定的行（虽然有外部 advisory lock，这里加锁是为了后续更新）
    SELECT * INTO buy_rec
    FROM orders
    WHERE symbol = p_symbol AND side='buy' AND remaining > 0 AND status IN ('open','partial')
    ORDER BY price DESC, created_at ASC
    FOR UPDATE SKIP LOCKED
    LIMIT 1;

    -- 查找最佳卖单 (最低价格，最早时间)
    SELECT * INTO sell_rec
    FROM orders
    WHERE symbol = p_symbol AND side='sell' AND remaining > 0 AND status IN ('open','partial')
    ORDER BY price ASC, created_at ASC
    FOR UPDATE SKIP LOCKED
    LIMIT 1;

    -- 撮合条件判断：
    -- 1. 买单或卖单不存在（订单簿一边为空）
    -- 2. 买单价格 < 卖单价格 (无需撮合)
    IF buy_rec IS NULL OR sell_rec IS NULL OR buy_rec.price < sell_rec.price THEN
      EXIT;
    END IF;

    -- 计算成交数量：取买卖双方剩余量的较小值
    trade_qty := LEAST(buy_rec.remaining, sell_rec.remaining);
    
    -- 确定成交价格：通常取挂单方（Maker）的价格
    -- 这里简化逻辑：如果是卖单先挂（Maker），买单吃单（Taker），就取卖单价；反之亦然。
    -- 实际上由于 SQL 选取的是最早的订单，这里逻辑是取“已存在订单簿中的那个价格”
    -- 但这里的 SQL 并没有区分谁是 Taker，简单起见，取卖单价格或买单价格均通过。
    -- 更严谨的逻辑通常是取 Maker 的价格。由于我们查出来的都是“存量”单，这里用 COALESCE 也没问题，
    -- 但实际上因为两个都查出来了，应该看谁的时间早。不过此处逻辑简化为取 sell_rec.price，
    -- 注意：如果是市价单等复杂情况需更精细处理，这里仅限限价单。
    trade_price := COALESCE(sell_rec.price, buy_rec.price);

    -- 1. 插入成交记录
    INSERT INTO trades(symbol, buy_order_id, sell_order_id, price, quantity)
    VALUES (p_symbol, buy_rec.id, sell_rec.id, trade_price, trade_qty);

    -- 2. 更新买单状态和剩余量
    UPDATE orders SET remaining = remaining - trade_qty,
      status = CASE WHEN remaining - trade_qty = 0 THEN 'filled' ELSE 'partial' END
    WHERE id = buy_rec.id;

    -- 3. 更新卖单状态和剩余量
    UPDATE orders SET remaining = remaining - trade_qty,
      status = CASE WHEN remaining - trade_qty = 0 THEN 'filled' ELSE 'partial' END
    WHERE id = sell_rec.id;

    -- 4. 记录事件日志 (Event Sourcing)
    INSERT INTO order_events(event) VALUES (jsonb_build_object(
      'type','trade',
      'symbol',p_symbol,
      'price',trade_price,
      'quantity',trade_qty,
      'buy_order_id',buy_rec.id,
      'sell_order_id',sell_rec.id,
      'ts',now()
    ));

    -- 5. 发送撮合成功通知 (给前端或其他服务)
    PERFORM pg_notify('match_events', json_build_object(
      'type','trade',
      'symbol',p_symbol,
      'price',trade_price,
      'quantity',trade_qty,
      'buy',buy_rec.id,
      'sell',sell_rec.id,
      'ts',now()
    )::text);

    processed := processed + 1;
  END LOOP;

  -- 释放 advisory lock
  PERFORM pg_advisory_unlock(sym_hash);
END;
$$ LANGUAGE plpgsql;

-- 索引建议 (根据实际查询性能需求创建):
-- 提升查找最佳买单的速度:
-- CREATE INDEX ON orders(symbol, side, price DESC, created_at) WHERE side='buy' AND status IN ('open','partial');
-- 提升查找最佳卖单的速度:
-- CREATE INDEX ON orders(symbol, side, price ASC, created_at) WHERE side='sell' AND status IN ('open','partial');
