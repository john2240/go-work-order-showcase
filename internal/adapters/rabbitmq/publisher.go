package rabbitmq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/john2240/go-work-order-showcase/internal/ports"
)

type Publisher struct {
	url        string
	connection *amqp.Connection
	channel    *amqp.Channel
	exchange   string
	confirms   <-chan amqp.Confirmation
	returns    <-chan amqp.Return
	closed     bool
	mu         sync.Mutex
}

func NewPublisher(url, exchange string) (*Publisher, error) {
	publisher := &Publisher{url: url, exchange: exchange}
	if err := publisher.connectLocked(); err != nil {
		return nil, err
	}
	return publisher, nil
}

func (p *Publisher) connectLocked() error {
	if p.closed {
		return errors.New("rabbitmq publisher is closed")
	}
	if p.connection != nil && !p.connection.IsClosed() && p.channel != nil && !p.channel.IsClosed() {
		return nil
	}
	p.invalidateLocked()
	connection, err := amqp.DialConfig(p.url, amqp.Config{Heartbeat: 10 * time.Second})
	if err != nil {
		return fmt.Errorf("dial rabbitmq: %w", err)
	}
	channel, err := connection.Channel()
	if err != nil {
		_ = connection.Close()
		return fmt.Errorf("open rabbitmq channel: %w", err)
	}
	if err := channel.ExchangeDeclare(p.exchange, "topic", true, false, false, false, nil); err != nil {
		_ = channel.Close()
		_ = connection.Close()
		return fmt.Errorf("declare exchange: %w", err)
	}
	if err := channel.Confirm(false); err != nil {
		_ = channel.Close()
		_ = connection.Close()
		return fmt.Errorf("enable publisher confirms: %w", err)
	}
	p.connection = connection
	p.channel = channel
	p.confirms = channel.NotifyPublish(make(chan amqp.Confirmation, 1))
	p.returns = channel.NotifyReturn(make(chan amqp.Return, 1))
	return nil
}

func (p *Publisher) Publish(ctx context.Context, message ports.OutboxMessage) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	body, err := json.Marshal(map[string]any{
		"id":                message.ID,
		"type":              message.Type,
		"aggregate_id":      message.AggregateID,
		"aggregate_version": message.AggregateVersion,
		"occurred_at":       message.OccurredAt,
		"payload":           json.RawMessage(message.Payload),
	})
	if err != nil {
		return err
	}
	for attempt := 0; attempt < 2; attempt++ {
		if err := p.connectLocked(); err != nil {
			return err
		}
		err = p.channel.PublishWithContext(ctx, p.exchange, message.Type, true, false, amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			MessageId:    message.ID,
			Type:         message.Type,
			Timestamp:    message.OccurredAt,
			Body:         body,
			Headers: amqp.Table{
				"aggregate_id":      message.AggregateID,
				"aggregate_version": message.AggregateVersion,
			},
		})
		if err != nil {
			p.invalidateLocked()
			continue
		}
		select {
		case returned, ok := <-p.returns:
			if !ok {
				err = errors.New("rabbitmq return channel closed")
				p.invalidateLocked()
				continue
			}
			return fmt.Errorf("message returned: %s", returned.ReplyText)
		case confirmation, ok := <-p.confirms:
			if !ok {
				err = errors.New("rabbitmq confirm channel closed")
				p.invalidateLocked()
				continue
			}
			if !confirmation.Ack {
				return fmt.Errorf("rabbitmq negatively acknowledged delivery %d", confirmation.DeliveryTag)
			}
			return nil
		case <-ctx.Done():
			p.invalidateLocked()
			return ctx.Err()
		}
	}
	return fmt.Errorf("publish after reconnect: %w", err)
}

func (p *Publisher) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	var channelErr, connectionErr error
	if p.channel != nil && !p.channel.IsClosed() {
		channelErr = p.channel.Close()
	}
	if p.connection != nil && !p.connection.IsClosed() {
		connectionErr = p.connection.Close()
	}
	p.channel = nil
	p.connection = nil
	if channelErr != nil {
		return channelErr
	}
	return connectionErr
}

func (p *Publisher) invalidateLocked() {
	if p.channel != nil && !p.channel.IsClosed() {
		_ = p.channel.Close()
	}
	if p.connection != nil && !p.connection.IsClosed() {
		_ = p.connection.Close()
	}
	p.channel = nil
	p.connection = nil
	p.confirms = nil
	p.returns = nil
}
