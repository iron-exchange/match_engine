package main

import (
	"database/sql"
	"flag"
	"log"
	"math/rand"
	"os"
	"sync"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib" // 使用 pgx 驱动
)

var (
	dsn      string
	numItems int
	isBuy    bool
	symbol   string
)

func init() {
	defaultDSN := "postgres://postgres:postgres@localhost:5432/matching_engine?sslmode=disable"
	if envDSN := os.Getenv("PG_DSN"); envDSN != "" {
		defaultDSN = envDSN
	}
	flag.StringVar(&dsn, "dsn", defaultDSN, "Postgres DSN")
	flag.IntVar(&numItems, "n", 100, "Number of orders to insert")
	flag.BoolVar(&isBuy, "buy", true, "Insert buy orders (false for sell)")
	flag.StringVar(&symbol, "symbol", "BTC-USDT", "Trading pair symbol")
}

func main() {
	flag.Parse()

	db, err := sql.Open("pgx", dsn)
	if err != nil {
		log.Fatalf("connect db err: %v", err)
	}
	defer db.Close()

	// 验证连接
	if err := db.Ping(); err != nil {
		log.Fatalf("ping db err: %v", err)
	}

	log.Printf("Starting load test: N=%d, Side=%v, Symbol=%s", numItems, isBuy, symbol)
	start := time.Now()

	var wg sync.WaitGroup
	workers := 10 // 并发 worker 数
	ch := make(chan int, 100)

	// 启动 Worker
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range ch {
				insertOrder(db)
			}
		}()
	}

	// 发送任务
	for i := 0; i < numItems; i++ {
		ch <- i
	}
	close(ch)
	wg.Wait()

	elapsed := time.Since(start)
	log.Printf("Done in %v. Throughput: %.1f ops/sec", elapsed, float64(numItems)/elapsed.Seconds())
}

func insertOrder(db *sql.DB) {
	// 随机价格和数量
	// 买: 29000-31000
	// 卖: 29000-31000
	price := 29000 + rand.Float64()*2000
	qty := 0.1 + rand.Float64()*2.0
	side := "buy"
	if !isBuy {
		side = "sell"
	}

	// 插入 orders 表
	// 注意：remaining 初始等于 quantity
	_, err := db.Exec(`
		INSERT INTO orders (symbol, side, price, quantity, remaining, status)
		VALUES ($1, $2, $3, $4, $5, 'open')
	`, symbol, side, price, qty, qty)

	if err != nil {
		log.Printf("insert err: %v", err)
	}
}
