package domain

import "context"

type MessageBroker interface {
	StartConsuming(ctx context.Context, batchSize int) (<-chan MessageBatch, error)
	NackBatch(tags []uint64) 
	AckBatch(tags []uint64)
}

type StockStateRepository interface {
	GetCurrentStockByFilters(ctx context.Context, filter map[string]StockFilter) (map[string][]StockBalance, error)
}

type ResponsePublisher interface {
	PublishResponce(ctx context.Context, queue string, response QueryResponse) error
}

type StockDataRepository interface {
	GetStocksByFilters(ctx context.Context, filter map[string]StockFilter) (map[string][]StockBalance, error)
}
