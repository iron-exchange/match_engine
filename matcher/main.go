package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"matching_engine/matcher/config"
	matchersvc "matching_engine/matcher/service"
)

func main() {
	// 1. 初始化配置
	cfg := config.Default()
	if dsn := os.Getenv("PG_DSN"); dsn != "" {
		cfg.DSN = dsn
	}

	// 2. 创建服务实例
	svc := matchersvc.New(cfg)

	// 3. 启动应用上下文
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 4. 监听退出信号
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sig
		log.Println("Received shutdown signal, shutting down...")
		cancel()
	}()

	// 5. 运行服务（支持自动重启）
	log.Println("Starting Matching Engine Service...")
	for {
		if ctx.Err() != nil {
			break
		}

		err := svc.Run(ctx)
		if err != nil {
			// 如果 Run 返回错误（例如 DB 连接断开），记录日志并等待后重启
			log.Printf("Service exited with error: %v. Restarting in 3s...", err)

			select {
			case <-time.After(3 * time.Second):
				continue
			case <-ctx.Done():
				break
			}
		} else {
			// 正常退出（如 ctx cancel）
			log.Println("Service exited normally.")
			return
		}
	}
}
