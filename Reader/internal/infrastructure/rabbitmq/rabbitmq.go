package rabbitmq

import (
	"context"
	"fmt"
	"reader/internal/domain"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

type RabbitMQBroker struct {
	ch *amqp.Channel
	queue string
}

func NewRabbitMQBroker(ch *amqp.Channel, queue string) (*RabbitMQBroker, error) {
	dlqExchange := "dlq_exchange"
	dlqQueue := queue + "_dlq"
	routingKeyDLQ := queue + "_dead_letter"

	err := ch.ExchangeDeclare(
		dlqExchange,
		"direct",
		true,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to declare DLQ queue: %w",err)
	}

	_, err = ch.QueueDeclare(dlqQueue, true, false, false, false, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to declare DLQ queue: %w", err)
	}
	
	err = ch.QueueBind(
		dlqQueue,
		routingKeyDLQ,
		dlqExchange,
		false,
		nil,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to bind DLQ to DLX: %w", err)
	}

	args := amqp.Table{
		"x-dead-letter-exchange": dlqExchange,
		"x-dead-letter-routing-key": routingKeyDLQ,
	}

	_, err = ch.QueueDeclare(
		queue,
		true,
		false,
		false,
		false,
		args,
	)

	if err != nil {
		return nil, fmt.Errorf("failed to declare main queue with DLX args: %w", err)
	}

	return &RabbitMQBroker{ch: ch, queue: queue}, nil
}

func (b * RabbitMQBroker) StartConsuming(ctx context.Context, batchSize int) (<-chan domain.MessageBatch, error) {
	err := b.ch.Qos(batchSize*2,0,false)
	if err != nil {
		return nil, fmt.Errorf("failed to set Qos: %w", err)
	}
	
	deliveries, err := b.ch.Consume(b.queue, "", false, false, false,false, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to start consuming: %w", err)
	}

	out := make(chan domain.MessageBatch)

	go func() {
		defer close(out)

		var tags []uint64
		var msgs []domain.Message

		ticker := time.NewTicker(200 * time.Millisecond)
		defer ticker.Stop()
		
		for {
			select {
			case <- ctx.Done():
				return 
			case d, ok := <- deliveries:
				if !ok {
					return 
				}
			tags =append(tags, d.DeliveryTag)
			msgs = append(msgs, domain.Message{
				Body: d.Body,
				DeliveryTag: d.DeliveryTag,
			})
			
			if len(msgs) >= batchSize {
				out <- domain.MessageBatch{DeliveryTags: tags, Messages: msgs}
				tags = nil
				msgs = nil
			}
			case <-ticker.C:
			if len(msgs) > 0 {
				out <- domain.MessageBatch{DeliveryTags: tags, Messages: msgs}
				tags = nil
				msgs = nil
			}	
		}


	}
	}()
	return out, nil
	
}

func (b *RabbitMQBroker) AckBatch(tags []uint64) {
	for _, tag := range tags {
		_ = b.ch.Ack(tag, false)
	}
}


func (b *RabbitMQBroker) NackBatch(tags []uint64) {
	for _, tag := range tags {
		_ = b.ch.Nack(tag, false, false)
	}
}