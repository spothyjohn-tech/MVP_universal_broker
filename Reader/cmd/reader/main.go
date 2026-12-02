package main

import (
	"context"
	"fmt"
	"sync/atomic"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"reader/internal/admin"
	"reader/internal/domain"
	clickh "reader/internal/infrastructure/Clickhouse"
	postgres "reader/internal/infrastructure/Postgres"
	"reader/internal/infrastructure/rabbitmq"
	"reader/internal/transport"
	"reader/internal/usecase"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
)

type countingBroker struct {
    domain.MessageBroker
    n *atomic.Int64
}
func (c *countingBroker) AckBatch(tags []uint64) {
    c.MessageBroker.AckBatch(tags)
    c.n.Add(int64(len(tags)))
}

func main() {
	slog.Info("Starting Ingestion Worker Service Node...")
	
	// Initialize core application configuration layers using cleanenv.
	cfg, err := domain.LoadConfig()
	if err != nil {
		slog.Error("Process boot failure: environment configuration configuration parsing crashed", "err", err)
		return
	}
	
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	
	conn, err := amqp.Dial(cfg.RabbitMQ.URL())
	if err != nil {
		slog.Error("Failed to connect to RabbitMQ", "err", err)
		os.Exit(1)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		slog.Error("Failed to open a channel", "err", err)
		os.Exit(1)
	}
	defer ch.Close()

	broker, err := rabbitmq.NewRabbitMQBroker(ch, "stocks_queue")
	if err != nil {
		slog.Error("Failed to init broker", "err", err)
		os.Exit(1)
	}

	publisher := rabbitmq.NewRabbitMQPublisher(ch)

	pgPool := initPostgresWithRetry(ctx, cfg.Postgres)
	if pgPool == nil {
		slog.Error("Failed to create postgres pool", "err", err)
		os.Exit(1)
	}
	slog.Info("Successfully connected to PostgreSQL")
	defer pgPool.Close()

	clhConn := initClickhouseWithRetry(ctx, cfg.ClickHouse)

	if clhConn == nil {
		slog.Error("Failed to connect to ClickHouse", "err", err)
		os.Exit(1)
	}
	slog.Info("Successfully connected to ClickHouse")
	defer clhConn.Close()

	chRepos := clickh.NewClickhouseRepository(clhConn)
	pgxRepos := postgres.NewPostgresRepository(pgPool)
		
	stockUseCase := usecase.NewStockUseCase(pgxRepos, chRepos, publisher)
	stockHandler := usecase.NewStockHandler(stockUseCase)

	// переделать - сделать инициализацию через env или другое место по хендлерам
	reg := make(transport.Registry)
	reg["stock"] = stockHandler

	var processed atomic.Int64
	wrapped := &countingBroker{MessageBroker: broker, n: &processed}
	worker := transport.NewWorker(wrapped, reg)

	

    adminSrv := admin.NewAdminServer(pgPool, clhConn, conn, "1c_requests", &processed)
    httpSrv := adminSrv.Start(":9090")
    defer func() {
        shutdownCtx, c := context.WithTimeout(context.Background(), 2*time.Second)
        defer c()
        _ = httpSrv.Shutdown(shutdownCtx)
    }()


	slog.Info("Worker is starting...")
	
	if err := worker.Run(ctx, cfg.Batch.Size); err != nil {
		slog.Error("Worker stopped with error", "err", err)
	}

	slog.Info("Worker gracefully stopped. All current batches processed. Exiting application.")
}

func initPostgresWithRetry(ctx context.Context, cfg domain.PostgresConfig) *pgxpool.Pool {
	pgConfig, err := pgxpool.ParseConfig(cfg.DSN())
	if err != nil {
		slog.Error("Database subsystem failure: parsing PostgreSQL DSN variables failed", "err", err)
		return nil
	}
	pgConfig.MaxConns = 20
	pgConfig.MinConns = 5
	pgConfig.MaxConnIdleTime = time.Hour

	var pool *pgxpool.Pool
	for i := 1; i <= 5; i++ {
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
		}
	}
	slog.Error("Failed to connect to PostgreSQL after multiple attempts")
	return nil
}

func initClickhouseWithRetry(ctx context.Context, cfg domain.ClickHouseConfig) clickhouse.Conn {
	var conn clickhouse.Conn
	var err error

	for i := 1; i <= 5; i ++ {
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
				slog.Info("Successfully connected to Clickhouse")
				return conn
			}
		}
		slog.Warn(fmt.Sprintf("Clickhouse not ready (attempt %d/5), retrying in 2s...", i), "err", err)
		if !sleepContext(ctx, 2*time.Second) {
			return nil
		}
	}
	slog.Error("Failed to connect to Clickhouse after multiple attempts")
	return nil
}

func sleepContext(ctx context.Context, delay time.Duration) bool {
	select {
	case <- ctx.Done():
		return false
	case <- time.After(delay):
		return false
	}
}