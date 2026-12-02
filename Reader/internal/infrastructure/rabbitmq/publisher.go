package rabbitmq

import (
	"context"
	"fmt"
	"reader/internal/domain"

	"github.com/bytedance/sonic"
	amqp "github.com/rabbitmq/amqp091-go"
)

type RabbitMQPublisher struct {
	ch *amqp.Channel
}

func NewRabbitMQPublisher(ch *amqp.Channel) *RabbitMQPublisher {
	return &RabbitMQPublisher{
		ch: ch,
	}
}

func (p *RabbitMQPublisher) PublishResponce(ctx context.Context, targetQueue string, resp domain.QueryResponse) error {
	body, err := sonic.Marshal(resp)
	if err != nil {
		return fmt.Errorf("failed to marshal response via sonic: %w", err)
	}

	err = p.ch.PublishWithContext( 
		ctx,
		"",
		targetQueue,
		false,
		false,
		amqp.Publishing{
			ContentType: "application/json",
			DeliveryMode: amqp.Persistent,
			Body: body,
		},
	)
	if err != nil {
		return fmt.Errorf("amqp publish failed: %w", err)
	}
	
	return nil
}
