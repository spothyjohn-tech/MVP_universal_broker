package transport

import (
	"context"
	"encoding/json"
	"log/slog"
	"reader/internal/domain"
	"sync"

	"github.com/bytedance/sonic"
)

type Worker struct {
	broker   domain.MessageBroker
	registry Registry
}

type queryRequestDTO struct {
	QueryID     string          `json:"request_id"`
	Entity      string          `json:"reply_to"`
	CurrentData bool            `json:"current_data"`
	Filter      json.RawMessage `json:"filter"` // Тут остаются сырые байты!
}

func NewWorker(broker domain.MessageBroker, registry Registry) *Worker {
	return &Worker{broker: broker, registry: registry}
}

func (w *Worker) Run(ctx context.Context, batchSize int) error {
	batches, err := w.broker.StartConsuming(ctx, batchSize)
	if err != nil {
		return err
	}
	
	var wg sync.WaitGroup

	for {
		select {
		case <-ctx.Done():
			slog.Info("Context canceled, stopping consumption of new batches... Waiting for active tasks to finish.")
			wg.Wait()
			slog.Info("All active batches successfully processed. Worker loop exited.")
			return nil
		case batch, ok := <-batches:
			if !ok {
				wg.Wait()
				return nil
			}
			wg.Add(1)
			go func(b domain.MessageBatch) {
				defer wg.Done()
				w.processBatchSafely(ctx, b)
			}(batch)
		}
	}
}

func (w Worker) processBatchSafely(ctx context.Context, batch domain.MessageBatch) {
	buckets := make(map[string][]PendingTask)
	var dlqTags []uint64
	for _, msg := range batch.Messages {
		var req queryRequestDTO

		if err := sonic.Unmarshal(msg.Body, &req); err != nil {
			slog.Error("Invalid base JSON structure, routing to DLQ immediately", "err", err)
			dlqTags = append(dlqTags, msg.DeliveryTag)
			continue
		}

		_, exists := w.registry[req.Entity]
		if !exists {
			slog.Error("No registered handler found for entity", "entity", req.Entity)
			dlqTags = append(dlqTags, msg.DeliveryTag)
			continue
		}

		buckets[req.Entity] = append(buckets[req.Entity], PendingTask{
			QueryID:     req.QueryID,
			DeliveryTag: msg.DeliveryTag,
			CurrentData: req.CurrentData,
			RawFilter:   req.Filter,
			ReplyTo:     req.Entity,
		})
	}
	if len(dlqTags) > 0 {
		w.broker.NackBatch(dlqTags)
	}

	for entityName, tasks := range buckets {
		handler := w.registry[entityName]

		successTags, err := handler.ProcessBatch(ctx, tasks)
		if err != nil {
			slog.Error("Batch execution failed for entity", "entity", entityName, "err", err)
			var failedTags []uint64
			for _, t := range tasks {
				failedTags = append(failedTags, t.DeliveryTag)
			}
			w.broker.NackBatch(failedTags)
			continue
		}
		if len(successTags) > 0 {
			w.broker.AckBatch(successTags)
		}
	}
}
