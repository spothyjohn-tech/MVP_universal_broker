package domain

import (
	"context"
)

type Message struct {
	Body        []byte
	DeliveryTag uint64
}

type MessageBroker interface {
	StartConsuming(ctx context.Context, batchSize int) (<-chan Message, error)
	AcknowledgeBatch(ctx context.Context, deliveryTags []uint64) error
	RejectToDLQ(ctx context.Context, deliveryTags uint64) error
	RejectBatchToDLQ(ctx context.Context, deliveryTags []uint64) error
	NackBatchForRetry(ctx context.Context, deliveryTags []uint64) error
}

type SalesRepository interface {
	SaveSalesBulk(ctx context.Context, sales []SalesPayload) error
	SaveStocksBulk(ctx context.Context, stocks []StocksPayload) error
}

type BalanceRepository interface {
	UpsertBalancesBulk(ctx context.Context, stocks []StocksPayload) error
}
