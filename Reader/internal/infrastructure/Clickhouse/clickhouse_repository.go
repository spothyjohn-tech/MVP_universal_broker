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

	for id, f := range filters {
		query, args := buildClickHouseQuery(f)

		rows, err := r.conn.Query(ctx, query, args...)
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
		// key := "stocks"
		// if id != nil {
		// 	key = *f.ProductID
		// 	fmt.Printf("CH RESULT MAP: %+v, EXPECTED KEY: %s\n", resultMap, f.ProductID)
		// }
		resultMap[id] = stocks
	}
	return resultMap, nil
}

func buildClickHouseQuery(f domain.StockFilter) (string, []any) {
	var args []any
	var sqlBuf strings.Builder

	sqlBuf.WriteString("SELECT product_id, warehouse_id, toFloat64(current_stock), period FROM stocks WHERE 1=1")

	if f.ProductID != nil {
		args = append(args, *f.ProductID)
		sqlBuf.WriteString(" AND product_id = ?")
	}
	if f.WarehouseID != nil {
		args = append(args, *f.WarehouseID)
		sqlBuf.WriteString(" AND warehouse_id = ?")
	}
	if f.CountMin != nil {
		args = append(args, *f.CountMin)
		sqlBuf.WriteString(" AND current_stock >= ?")
	}
	if f.CountMax != nil {
		args = append(args, *f.CountMax)
		sqlBuf.WriteString(" AND current_stock <= ?")
	}

	if f.Limit > 0 {
		args = append(args, f.Limit)
		sqlBuf.WriteString(" LIMIT ?")
	} else {
		sqlBuf.WriteString(" LIMIT 1")
	}

	if f.Offset > 0 {
		args = append(args, f.Offset)
		sqlBuf.WriteString(" OFFSET ?")
	}
	return sqlBuf.String(), args
}
