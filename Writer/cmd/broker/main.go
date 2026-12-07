package main

import (
	"broker/internal/domain"
	ch_infra "broker/internal/infrastructure/clickhouse"
	"broker/internal/infrastructure/postgres"
	"broker/internal/infrastructure/rabbitmq"
	"broker/internal/usecase"
	"broker/lib/logger"
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	_ "github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	_ "github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {

	logFile, err := logger.InitLogger("app.log")
	if err != nil {
		os.Exit(1)
	}
	defer logFile.Close()

	slog.Info("Starting Ingestion Worker Service Node...")
	

	cfg, err := domain.LoadConfig()
	if err != nil {
		slog.Error("Process boot failure: environment configuration configuration parsing crashed", "err", err)
		return
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pgPool := initPostgresWithRetry(ctx, cfg.Postgres)
	if pgPool == nil {
		return
	}
	defer pgPool.Close()

	chConn := initClickhouseWithRetry(ctx, cfg.ClickHouse)
	if chConn == nil {
		return
	}
	defer chConn.Close()

	if err := runMigrations(ctx, pgPool, chConn); err != nil {
		slog.Error("Database migration failed", "err", err)
		os.Exit(1)
	}

	postgresRepo := postgres.NewBalanceRepository(pgPool)
	clickhouseRepo := ch_infra.NewSalesRepository(chConn)

	var wg sync.WaitGroup
	wg.Add(1)

	go func() {
		defer wg.Done()
		runWorkerLoop(ctx, cfg, clickhouseRepo, postgresRepo)
	}()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	<-sigChan
	slog.Info("Termination interceptor triggered. Shutting down streaming infrastructure cleanly...")
	
	cancel()  
	wg.Wait() 

	slog.Info("Ingestion server node completely stopped. Resources detached successfully.")
}

func runWorkerLoop(ctx context.Context, cfg *domain.AppConfig, clichouseRepo domain.SalesRepository, postgresRepo domain.BalanceRepository) {
	for {
		if ctx.Err() != nil {
			return
		}
		slog.Info("Attempting to connect to RabbitMQ...")
		rmqConn, err := amqp.Dial(cfg.RabbitMQ.URL())
		if err != nil {
			slog.Error("RabbitMQ dial failed, retrying in 5s...", "err", err)
			if !sleepContext(ctx, 5*time.Second) { return }
			continue
		}
		rmqCh, err := rmqConn.Channel()
		if err != nil {
			slog.Error("RabbitMQ channel creation failed, retrying...", "err", err)
			rmqConn.Close()
			if !sleepContext(ctx, 5*time.Second) { return }
			continue
		}
		rabbitmqBroker, err := rabbitmq.NewRabbitMQBroker(rmqCh, "1c_requests")
		if err != nil {
			slog.Error("RabbitMQ channel creation failed, retrying...", "err", err)
			rmqConn.Close()
			if !sleepContext(ctx, 5*time.Second) { return }
			continue
		}
		processor := usecase.NewBatchProcessor(
			rabbitmqBroker,
			clichouseRepo,
			postgresRepo,
			cfg.Batch.Size,
			cfg.Batch.Timeout,
		)
		slog.Info("Highload Clean Architecture Worker kernel successfully initialized and running.")

		// Блокирующий вызов. Вернет ошибку, если канал упадет
		err = processor.Execute(ctx)

		// Очищаем ресурсы перед новой попыткой
		rmqCh.Close()
		rmqConn.Close()

		if err != nil && err != context.Canceled {
			slog.Error("Pipeline processing failure, reconnecting in 3s...", "err", err)
			if !sleepContext(ctx, 3*time.Second) { return }
		}
	}
}

func initPostgresWithRetry(ctx context.Context, cfg domain.PostgresConfig) *pgxpool.Pool {
	pgConfig, err := pgxpool.ParseConfig(cfg.DSN())
	if err != nil {
		slog.Error("Database subsystem failure: parsing PostgreSQL DSN variables failed", "err", err)
		return nil
	}
	pgConfig.MaxConns = 20
	pgConfig.MinConns = 5
	pgConfig.MaxConnLifetime = time.Hour
	
	var pool *pgxpool.Pool
	for i := 1; i <= 5; i++ {
		// Утечка пула
		if pool != nil { 
			pool.Close() 
		}
		pool, err = pgxpool.NewWithConfig(ctx, pgConfig)
		if err == nil {
			err = pool.Ping(ctx)
			if err == nil {
				slog.Info("Successfully connected to PostgreSQL")
				return pool
			}
			slog.Warn(fmt.Sprintf("PostgreSQL not ready (attempt %d/5), retrying in 2s...", i), "err", err)
			if !sleepContext(ctx, 2*time.Second) { return nil }
		}
	}
	slog.Error("Failed to connect to PostgreSQL after multiple attempts")
	return nil
}

func initClickhouseWithRetry(ctx context.Context, cfg domain.ClickHouseConfig) clickhouse.Conn {
	var conn clickhouse.Conn
	var err error
	
	for i := 1; i <= 5; i++ {
		conn, err = clickhouse.Open(&clickhouse.Options{
			Addr: []string{cfg.Host + ":" + strconv.Itoa(cfg.Port)},
			Auth: clickhouse.Auth{
				Database: cfg.Database,
				Username: cfg.User,
				Password: cfg.Password,
			},
			DialTimeout: cfg.Timeout,
		})
		if err == nil {
			err = conn.Ping(ctx)
			if err == nil {
				slog.Info("Successfully connected to ClickHouse")
				return conn
			}
		}
		slog.Warn(fmt.Sprintf("ClickHouse not ready (attempt %d/5), retrying in 2s...", i), "err", err)
		if !sleepContext(ctx, 2*time.Second) { return nil }
	}
	slog.Error("Failed to connect to ClickHouse after multiple attempts")
	return nil
}

func sleepContext(ctx context.Context, delay time.Duration) bool {
	select {
	case <- ctx.Done():
		return false
	case <- time.After(delay):
		return true
	}
}

func runMigrations(ctx context.Context, pgPool *pgxpool.Pool, chConn clickhouse.Conn) error {
pgSQL, err := os.ReadFile("migrations/postgres.sql")
	if err != nil {
		return fmt.Errorf("failed to read postgres.sql: %w", err)
	}

	conn, err := pgPool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("failed to acquire pg conn: %w", err)
	}
	defer conn.Release()

	// Ставим замок: если второй сервис запустился в ту же миллисекунду, он встанет в очередь и подождёт
	if _, err := conn.Exec(ctx, "SELECT pg_advisory_lock(777888999)"); err != nil {
		return fmt.Errorf("failed to acquire pg lock: %w", err)
	}
	defer func() {
		_, _ = conn.Exec(context.Background(), "SELECT pg_advisory_unlock(777888999)")
	}()

	if _, err := conn.Exec(ctx, string(pgSQL)); err != nil {
		return fmt.Errorf("postgres migration failed: %w", err)
	}
	slog.Info("PostgreSQL migrations applied")

	chSQL, err := os.ReadFile("migrations/clickhouse.sql")
	if err != nil {
		return fmt.Errorf("failed to read clickhouse.sql: %w", err)
	}

	for _, q := range strings.Split(string(chSQL), ";") {
		q = strings.TrimSpace(q)
		if q == "" {
			continue
		}
		if err := chConn.Exec(ctx, q); err != nil {
			return fmt.Errorf("clickhouse migration failed: %w", err)
		}
	}
	slog.Info("ClickHouse migrations applied")

	return nil
}