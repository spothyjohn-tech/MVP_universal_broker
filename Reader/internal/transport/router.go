package transport

import (
	"context"
	"encoding/json"
)

type PendingTask struct {
	QueryID     string
	DeliveryTag uint64
	CurrentData bool
	RawFilter   json.RawMessage
	ReplyTo     string
}

type EntityHandler interface {
	ProcessBatch(ctx context.Context, tasks []PendingTask) ([]uint64, error)
}

type Registry map[string]EntityHandler
