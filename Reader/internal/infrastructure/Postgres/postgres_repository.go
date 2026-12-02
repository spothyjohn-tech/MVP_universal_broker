package postgres

import (
	"context"
	"fmt"
	"reader/internal/domain"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type PostgresRepository struct {
	pgPool *pgxpool.Pool
}

func NewPostgresRepository(pgPool *pgxpool.Pool) (*PostgresRepository) {
	return &PostgresRepository{
		pgPool: pgPool,
	}
}

func (p *PostgresRepository) GetCurrentStockByFilters(ctx context.Context, filter map[string]domain.StockFilter) (map[string][]domain.StockBalance, error){
	batch := &pgx.Batch{}
	resultMap := make(map[string][]domain.StockBalance, len(filter))

	for id, f := range filter {
		query, args := buildQuery(f)
		batch.Queue(query,args...).Query(func(rows pgx.Rows) error {
			items, err := pgx.CollectRows(rows, pgx.RowToStructByName[domain.StockBalance])
			if err != nil {
				return err
			}
			resultMap[id] = items
			return nil
		})
	}
	if err := p.pgPool.SendBatch(ctx, batch).Close(); err != nil {
		return nil, fmt.Errorf("batch execution failed: %w", err)
	}
	
	return resultMap, nil
	
	// for _, f := range filter {
	// 	query, args := buildQuery(f)
	// 	batch.Queue(query, args...)
	// }
	// stocks := p.pgPool.SendBatch(ctx, batch)
	// defer stocks.Close()
	
	// resultMap := make(map[string][]domain.StockBalance, len(filter))

	// for i := 0; i < len(filter); i++ {
	// 	rows, err := stocks.Query()
	// 	if err != nil {
	// 		return nil, fmt.Errorf("failed to execute batch query at index %d: %w", i, err)
	// 	}
	// 	stocks, err := pgx.CollectRows(rows, pgx.RowToStructByName[domain.StockBalance])
	// 	if err != nil {
	// 		return nil, fmt.Errorf("failed to collect rows for filter %d: %w", i, err)
	// 	}
	// 	resultMap["stocks"] = stocks
	// }

}

func buildQuery(f domain.StockFilter) (string, []any) {
	args := make([]any, 0, 7)

	var sqlBuf strings.Builder
	sqlBuf.WriteString("SELECT product_id, warehouse_id, current_stock, updated_at FROM stock_tables WHERE 1=1")

	if f.ProductID != nil {
		args = append(args, f.ProductID)
		fmt.Fprintf(&sqlBuf, " product_id = $%d", len(args))
	}
	if f.WarehouseID != nil {
		args = append(args, f.WarehouseID)
		fmt.Fprintf(&sqlBuf, " AND warehouse_id = $%d", len(args))
	}

	args = append(args, f.Limit)
	fmt.Fprintf(&sqlBuf, " LIMIT $%d", len(args))

	args = append(args, f.Offset)
	fmt.Fprintf(&sqlBuf, " OFFSET $%d", len(args))

	return sqlBuf.String(), args
}