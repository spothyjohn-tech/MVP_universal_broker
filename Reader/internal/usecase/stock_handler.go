package usecase

import (
	"context"
	"fmt"
	"log/slog"
	"reader/internal/domain"
	"reader/internal/transport"

	"github.com/bytedance/sonic"
)

type StockHandler struct {
	stockUseCase *StockUseCase
}

func NewStockHandler(uc *StockUseCase) *StockHandler {
	return &StockHandler{stockUseCase: uc}
}

func (h *StockHandler) ProcessBatch(ctx context.Context, tasks []transport.PendingTask) ([]uint64, error) {
	var validRequests []domain.QueryRequest
	var successTags []uint64
	var countCurrentData int

	for _, task := range tasks {
		var filter domain.StockFilter
		if err := sonic.Unmarshal(task.RawFilter, &filter); err != nil {
			slog.Error("Failed to parse stock filter fields, dropping message to DLQ", "err", err, "query_id", task.QueryID)
			continue
		}
		// TO DO: SETIING
		if filter.Limit > 1000 || filter.Limit <= 0 {
			filter.Limit = 1000
		}
		
		if task.CurrentData {
			countCurrentData += 1
		}

		validRequests = append(validRequests, domain.QueryRequest{
			QueryID: task.QueryID,
			Entity: task.ReplyTo,
			CurrentData: task.CurrentData,
			Filter: filter,
		})
		successTags = append(successTags, task.DeliveryTag)
	}

	err := h.stockUseCase.ExecuteBatch(ctx, validRequests, countCurrentData)
	if err != nil {
		return nil, fmt.Errorf("usecase batch processing failed: %w", err)
	}

	return successTags, nil
}