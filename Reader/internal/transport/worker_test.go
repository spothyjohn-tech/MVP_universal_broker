package transport_test

import (
	"context"
	"encoding/json"
	"reader/internal/domain"
	"reader/internal/transport"
	"testing"
)

type MockBroker struct {
	batches chan domain.MessageBatch
}

func (m *MockBroker) StartConsuming(ctx context.Context, batchSize int) (<-chan domain.MessageBatch, error) {
	return m.batches, nil
}

func (m *MockBroker) AckBatch(tags []uint64) {}
func (m *MockBroker) NackBatch(tags []uint64) {}

type MockHandler struct{}

func (mh *MockHandler) ProcessBatch(ctx context.Context, tasks []transport.PendingTask) ([]uint64, error) {
	var tags []uint64
	for _, t := range tasks {
		tags = append(tags, t.DeliveryTag)
	}
	return tags, nil
}

func BenchmarkWorkerThroughput(b *testing.B) {
	batchesChan := make(chan domain.MessageBatch, 1000)
	broker := &MockBroker{batches: batchesChan}

	registry := make(transport.Registry)
	registry["stock"] = &MockHandler{}

	worker := transport.NewWorker(broker, registry)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		_ = worker.Run(ctx, 50)
	}()
	
	req := domain.QueryRequest{
		QueryID: "load_test_id",
		Entity: "stock",
		CurrentData: true,
		Filter: json.RawMessage(`{"product_id": "prod-123", "limit": 10}`),
	}
	body, _ := json.Marshal(req)

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		var msgs []domain.Message
		var tags []uint64

		for j := 0; j < 50; j++ {
			tag := uint64(i*50 + j + 1)
			msgs = append(msgs, domain.Message{
				Body: body,
				DeliveryTag: tag,
			})
			tags = append(tags, tag)
		}

		batchesChan <- domain.MessageBatch{
			DeliveryTags: tags,
			Messages: msgs,
		}
	}
	cancel()
}