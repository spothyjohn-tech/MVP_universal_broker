package domain

import (
	"math"
	"time"
)

// Message represents the internal decoupled event contract inside the UseCase layer.
type Message struct {
	Body        []byte
	DeliveryTag uint64
}

type MessageBatch struct {
	DeliveryTags []uint64
	Messages     []Message
}

type StockBalance struct {
	ProductID    string    `json:"product_id"`
	WarehouseID  string    `json:"warehouse_id"`
	CurrentStock float64   `json:"current_stock"`
	UpdatedAt    time.Time `json:"updated_at"`
}

type StockFilter struct {
	ProductID   *string `json:"product_id"`
	WarehouseID *string `json:"warehouse_id"`
	CountEqual  *int    `json:"count_equal"`
	CountMin    *int    `json:"count_min"`
	CountMax    *int    `json:"count_max"`
	Limit       int     `json:"limit"`
	Offset      int     `json:"offset"`
}

type QueryRequest struct {
	QueryID     string `json:"request_id"`
	Entity      string `json:"reply_to"`
	CurrentData bool   `json:"current_data"`
	Filter      any    `json:"filter"`
}

type QueryResponse struct {
	QueryID string      `json:"request_id"`
	Data    interface{} `json:"data,omitempty"`
	Error   string      `json:"error,omitempty"`
}

type StocksPayload struct {
	ID           string    `json:"id"`
	ProductID    string    `json:"product_id"`
	WarehouseID  string    `json:"warehouse_id"`
	CurrentStock float64   `json:"current_stock"`
	Period       time.Time `json:"period"`
}

type BatchData struct {
	QueryStocks []QueryRequest
}

func RoundToTwoDecimal(val float64) float64 {
	return math.Round(val*100) / 100
}
