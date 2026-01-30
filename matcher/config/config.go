package config

import "time"

// Config 是全局配置结构体，目前涵盖 matcher 服务参数。
// 如后续有其他子服务，可在此扩展。
type Config struct {
	DSN            string        // PostgreSQL 连接串
	BatchSize      int           // 每次调用 fn_match_symbol 的最大撮合笔数
	HeartbeatEvery time.Duration // LISTEN 连接心跳间隔
	BackoffOnError time.Duration // WaitForNotification 出错后的退避
	FallbackProbe  time.Duration // 兜底轻拉扫描间隔
}

// Default 返回默认配置
func Default() Config {
	return Config{
		DSN:            "postgres://postgres:postgres@localhost:5432/matching_engine?sslmode=disable",
		BatchSize:      200,
		HeartbeatEvery: 5 * time.Second,
		BackoffOnError: 200 * time.Millisecond,
		FallbackProbe:  5 * time.Second,
	}
}
