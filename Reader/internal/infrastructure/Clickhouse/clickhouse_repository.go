package clickhouse

import (
	"context"
	"fmt"
	"reader/internal/domain"
	"strings"

	"github.com/ClickHouse/clickhouse-go/v2"
)

type ClickhouseRepository struct {
	conn clickhouse.Conn
}

func NewClickhouseRepository(conn clickhouse.Conn) *ClickhouseRepository {
	return &ClickhouseRepository{
		conn: conn,
	}
}

func (r *ClickhouseRepository) GetStocksByFilters(ctx context.Context, filters map[string]domain.StockFilter) (map[string][]domain.StockBalance, error) {
	resultMap := make(map[string][]domain.StockBalance)

	for _, f := range filters {
		query, args := buildClickHouseQuery(f)
		
		rows, err := r.conn.Query(ctx,query, args...)
		if err != nil {
			return nil, fmt.Errorf("failed to execute clickhouse query: %w", err)
		}
		var stocks []domain.StockBalance
		for rows.Next() {
			var sb domain.StockBalance
			if err := rows.Scan(
				&sb.ProductID,
				&sb.WarehouseID,
				&sb.CurrentStock,
				&sb.UpdatedAt,
			); err != nil {
				rows.Close()
				return nil, fmt.Errorf("failed to scan clickhouse row: %w", err)
			}
			stocks = append(stocks, sb)
		}
		rows.Close()

		if err := rows.Err(); err != nil {
			return nil, fmt.Errorf("clickhouse rows iteration error: %w", err)
		}
		// TO DO: сделать скорее всего передаваемый ключ, или так чтобы он уже стоял в мапе
		key := "stocks"
		if f.ProductID != nil {
			key = *f.ProductID
		}
		resultMap[key] = append(resultMap[key], stocks...)
	}
	return resultMap, nil
}

func buildClickHouseQuery(f domain.StockFilter) (string, []any) {
	var args []any
	var sqlBuf strings.Builder

	sqlBuf.WriteString("SELECT product_id, warehouse_id, current_stock, updated_at FROM stock_tables WHERE 1=1")

	if f.ProductID != nil {
		args = append(args, *f.ProductID)
		fmt.Fprintf(&sqlBuf, " AND product_id = $%d", len(args))
	}

	if f.WarehouseID != nil {
		args = append(args, *f.WarehouseID)
		fmt.Fprintf(&sqlBuf, " AND warehouse_id = $%d", len(args))
	}

	if f.Limit > 0 {
		args = append(args, f.Limit)
		fmt.Fprintf(&sqlBuf, " LIMIT $%d", len(args))
	} else {
		sqlBuf.WriteString(" LIMIT 1")
	}

	if f.Offset > 0 {
		args = append(args, f.Offset)
		fmt.Fprintf(&sqlBuf, " OFFSET $%d", len(args))
	}

	return sqlBuf.String(), args
}