package service

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"time"

	"matching_engine/matcher/config"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

const (
	channelNewOrder = "match_new_order"
	channelEvents   = "match_events"
)

// Service 封装撮合守护逻辑：监听 NOTIFY、心跳检测、兜底轻拉、调用撮合函数。
type Service struct {
	cfg config.Config
}

func New(cfg config.Config) *Service {
	return &Service{cfg: cfg}
}

// Run 启动监听循环：
// - LISTEN match_new_order / match_events
// - 定期心跳验证连接
// - 低频兜底扫描，防 NOTIFY 偶发丢失
// - 收到通知即调用 fn_match_symbol
func (s *Service) Run(ctx context.Context) error {
	log.Printf("Connecting to DB... DSN len=%d", len(s.cfg.DSN))
	conn, err := pgx.Connect(ctx, s.cfg.DSN)
	if err != nil {
		return err
	}
	defer conn.Close(ctx)

	if _, err := conn.Exec(ctx, "LISTEN "+channelNewOrder); err != nil {
		return err
	}
	if _, err := conn.Exec(ctx, "LISTEN "+channelEvents); err != nil {
		return err
	}

	log.Println("Matching Engine Started: listening on", channelNewOrder, "and", channelEvents)

	// 计算 WaitForNotification 超时，用较小的 pollInterval 兼容心跳和兜底任务
	pollInterval := s.cfg.HeartbeatEvery
	if s.cfg.FallbackProbe < pollInterval {
		pollInterval = s.cfg.FallbackProbe
	}

	lastHeartbeat := time.Now()
	lastProbe := time.Now()

	for {
		if ctx.Err() != nil {
			return nil
		}

		waitCtx, cancel := context.WithTimeout(ctx, pollInterval)
		notification, err := conn.WaitForNotification(waitCtx)
		cancel()

		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				// 超时正常，进入周期任务
			} else if ctx.Err() != nil {
				return nil
			} else {
				// 其他错误视为连接/网络异常，交由上层重启
				log.Printf("wait notify error: %v", err)
				time.Sleep(s.cfg.BackoffOnError)
				return err
			}
		}

		if notification != nil {
			s.handleNotification(ctx, conn, notification)
		}

		now := time.Now()
		if now.Sub(lastHeartbeat) >= s.cfg.HeartbeatEvery {
			if _, err := conn.Exec(ctx, "SELECT 1"); err != nil {
				log.Printf("heartbeat failed: %v", err)
				return err
			}
			lastHeartbeat = now
		}

		if now.Sub(lastProbe) >= s.cfg.FallbackProbe {
			s.fallbackSweep(ctx, conn)
			lastProbe = now
		}
	}
}

// handleNotification 处理 NOTIFY 消息
func (s *Service) handleNotification(ctx context.Context, conn *pgx.Conn, n *pgconn.Notification) {
	switch n.Channel {
	case channelNewOrder:
		symbol := n.Payload
		if symbol == "" {
			return
		}
		if err := s.runMatch(ctx, conn, symbol); err != nil {
			log.Printf("match error for %s: %v", symbol, err)
		}
	case channelEvents:
		s.handleEvent(n.Payload)
	default:
		log.Printf("unknown channel %s payload %s", n.Channel, n.Payload)
	}
}

// runMatch 调用数据库函数 fn_match_symbol，单次处理一个 symbol
func (s *Service) runMatch(ctx context.Context, conn *pgx.Conn, symbol string) error {
	_, err := conn.Exec(ctx, "SELECT fn_match_symbol($1, $2)", symbol, s.cfg.BatchSize)
	return err
}

// handleEvent 消费 match_events 频道
func (s *Service) handleEvent(payload string) {
	if payload == "" {
		return
	}
	var evt map[string]any
	if err := json.Unmarshal([]byte(payload), &evt); err != nil {
		log.Printf("event decode error: %v payload=%s", err, payload)
		return
	}
	log.Printf(">> EVENT: %v", evt)
}

// fallbackSweep 兜底扫描：低频扫描活跃 symbol，防 NOTIFY 丢失。
func (s *Service) fallbackSweep(ctx context.Context, conn *pgx.Conn) {
	rows, err := conn.Query(ctx, `
        SELECT DISTINCT symbol
        FROM orders
        WHERE remaining > 0 AND status IN ('open','partial')
        ORDER BY symbol
        LIMIT 20
    `)
	if err != nil {
		log.Printf("fallback sweep query failed: %v", err)
		return
	}
	defer rows.Close()

	for rows.Next() {
		var symbol string
		if err := rows.Scan(&symbol); err != nil {
			continue
		}
		if err := s.runMatch(ctx, conn, symbol); err != nil {
			log.Printf("fallback match %s err: %v", symbol, err)
		}
	}
}
