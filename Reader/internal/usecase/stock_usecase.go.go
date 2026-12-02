package usecase

import (
	"context"
	"fmt"
	"reader/internal/domain"
)

type StockUseCase struct {
	postgresRepo   domain.StockStateRepository
	clickhouseRepo domain.StockDataRepository
	publisher      domain.ResponsePublisher
}

func NewStockUseCase(pg domain.StockStateRepository, ch domain.StockDataRepository, pub domain.ResponsePublisher) *StockUseCase {
	return &StockUseCase{
		postgresRepo: pg,
		clickhouseRepo: ch,
		publisher: pub,
	}
}

func (uc *StockUseCase) ExecuteBatch(ctx context.Context, tasks []domain.QueryRequest, countCurrentData int) error {
	if len(tasks) == 0 {
		return nil
	}

	pgFilters := make(map[string]domain.StockFilter, countCurrentData)
	chFilters := make(map[string]domain.StockFilter, len(tasks) - countCurrentData)

	for _, task := range tasks {
		if filter,ok := task.Filter.(domain.StockFilter); ok {
			if task.CurrentData {
				pgFilters[task.QueryID] = filter
			} else {
				chFilters[task.QueryID] = filter
			}
		}
		
		// allBalances := make(map[string][]domain.StockBalance)
		
		if len(pgFilters) > 0 {
			pgResults, err := uc.postgresRepo.GetCurrentStockByFilters(ctx, pgFilters)
			if err != nil {
				return fmt.Errorf("postgress batch failed: %w", err)
			}
			var responce domain.QueryResponse
			responce.QueryID = task.QueryID

			if balance, found := pgResults[task.QueryID]; found {
				responce.Data = balance
			} else {
				responce.Error = "Stock not found"
			}
			
			err = uc.publisher.PublishResponce(ctx, task.Entity, responce)
			if err != nil {
				return  fmt.Errorf("failed to publish response for request %s: %w", task.QueryID, err)
			}
			// for _, v := range pgResults {
			// 	allBalances[task.QueryID] = v
			// }
		}
		
		if len(chFilters) > 0 {
			chResults, err := uc.clickhouseRepo.GetStocksByFilters(ctx, chFilters)
			if err != nil {
				return fmt.Errorf("clickhouse batch failed: %w", err)
			}
			var responce domain.QueryResponse
			responce.QueryID = task.QueryID

			if balance, found := chResults[task.QueryID]; found {
				responce.Data = balance
			} else {
				responce.Error = "Stock not found"
			}
			
			err = uc.publisher.PublishResponce(ctx, task.Entity, responce)
			if err != nil {
				return  fmt.Errorf("failed to publish response for request %s: %w", task.QueryID, err)
			}
			// for _, v := range chResults {
			// 	allBalances[task.QueryID] = v
			// }
		}

		// for _, task := range tasks {
		// 	// filter, _ := task.Filter.(domain.StockFilter)

		// 	var responce domain.QueryResponse
		// 	responce.QueryID = task.QueryID

		// 	if balance, found := pgResults[task.QueryID]; found {
		// 		responce.Data = balance
		// 	} else {
		// 		responce.Error = "Stock not found"
		// 	}
			
		// 	err := uc.publisher.PublishResponce(ctx, task.Entity, responce)
		// 	if err != nil {
		// 		return  fmt.Errorf("failed to publish response for request %s: %w", task.QueryID, err)
		// 	}
		// }

	}
	return nil
}

