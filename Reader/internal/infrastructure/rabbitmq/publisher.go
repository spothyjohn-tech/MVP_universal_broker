package rabbitmq

import (
	"context"
	"fmt"
	"reader/internal/domain"
	"sync"

	"github.com/bytedance/sonic"
	amqp "github.com/rabbitmq/amqp091-go"
)

type RabbitMQPublisher struct {
	ch *amqp.Channel
	targetQueue string
	mu          sync.Mutex
}

func NewRabbitMQPublisher(ch *amqp.Channel, targetQueue string) (*RabbitMQPublisher, error) {
	_, err := ch.QueueDeclare(
		targetQueue,
		true,  // durable (сохранять при перезапуске RabbitMQ)
		false, // autoDelete
		false, // exclusive
		false, // noWait
		nil,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to declare response queue %s: %w", targetQueue, err)
	}

	return &RabbitMQPublisher{
		ch:          ch,
		targetQueue: targetQueue,
	}, nil
}

func (p *RabbitMQPublisher) PublishResponce(ctx context.Context, resp domain.QueryResponse) error {
	body, err := sonic.Marshal(resp)
	if err != nil {
		return fmt.Errorf("failed to marshal response via sonic: %w", err)
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	err = p.ch.PublishWithContext(
		ctx,
		"",
		p.targetQueue,
		false,
		false,
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			Body:         body,
		},
	)
	if err != nil {
		return fmt.Errorf("amqp publish failed: %w", err)
	}

	return nil
}
