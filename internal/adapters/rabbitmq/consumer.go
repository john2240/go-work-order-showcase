package rabbitmq

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/john2240/go-work-order-showcase/internal/platform/workerpool"
)

type EventHandler func(context.Context, []byte) error

type ConsumerConfig struct {
	URL            string
	Exchange       string
	Queue          string
	ConsumerTag    string
	Workers        int
	QueueSize      int
	HandlerTimeout time.Duration
	MaxRetries     int
}

type Consumer struct {
	connection *amqp.Connection
	channel    *amqp.Channel
	deliveries <-chan amqp.Delivery
	config     ConsumerConfig
	handler    EventHandler
	logger     *slog.Logger
	pool       *workerpool.Pool[amqp.Delivery]
	ackMu      sync.Mutex
}

func NewConsumer(config ConsumerConfig, handler EventHandler, logger *slog.Logger) (*Consumer, error) {
	connection, err := amqp.DialConfig(config.URL, amqp.Config{Heartbeat: 10 * time.Second})
	if err != nil {
		return nil, fmt.Errorf("dial rabbitmq consumer: %w", err)
	}
	channel, err := connection.Channel()
	if err != nil {
		_ = connection.Close()
		return nil, err
	}
	if err := declareConsumerTopology(channel, config); err != nil {
		_ = channel.Close()
		_ = connection.Close()
		return nil, err
	}
	if err := channel.Qos(config.Workers*2, 0, false); err != nil {
		_ = channel.Close()
		_ = connection.Close()
		return nil, err
	}
	deliveries, err := channel.Consume(config.Queue, config.ConsumerTag, false, false, false, false, nil)
	if err != nil {
		_ = channel.Close()
		_ = connection.Close()
		return nil, err
	}
	consumer := &Consumer{
		connection: connection, channel: channel, deliveries: deliveries,
		config: config, handler: handler, logger: logger,
	}
	consumer.pool = workerpool.New(config.Workers, config.QueueSize, consumer.handle)
	return consumer, nil
}

func (c *Consumer) Run(ctx context.Context) error {
	c.pool.Start(ctx)
	defer c.pool.Close()
	c.logger.Info("rabbitmq consumer started", "queue", c.config.Queue, "workers", c.config.Workers)
	for {
		select {
		case <-ctx.Done():
			_ = c.channel.Cancel(c.config.ConsumerTag, false)
			return nil
		case delivery, ok := <-c.deliveries:
			if !ok {
				return fmt.Errorf("rabbitmq delivery channel closed")
			}
			if err := c.pool.Submit(ctx, delivery); err != nil {
				return err
			}
		}
	}
}

func (c *Consumer) Close() error {
	channelErr := c.channel.Close()
	connectionErr := c.connection.Close()
	if channelErr != nil {
		return channelErr
	}
	return connectionErr
}

func (c *Consumer) handle(parent context.Context, delivery amqp.Delivery) {
	var err error
	for attempt := 1; attempt <= c.config.MaxRetries; attempt++ {
		ctx, cancel := context.WithTimeout(parent, c.config.HandlerTimeout)
		err = c.handler(ctx, delivery.Body)
		cancel()
		if err == nil {
			c.ackMu.Lock()
			ackErr := delivery.Ack(false)
			c.ackMu.Unlock()
			if ackErr != nil {
				c.logger.Error("ack rabbitmq delivery", "message_id", delivery.MessageId, "error", ackErr)
			}
			return
		}
		select {
		case <-time.After(time.Duration(attempt) * 100 * time.Millisecond):
		case <-parent.Done():
			return
		}
	}
	c.logger.Error("event handler exhausted retries", "message_id", delivery.MessageId, "type", delivery.Type, "error", err)
	c.ackMu.Lock()
	nackErr := delivery.Nack(false, false)
	c.ackMu.Unlock()
	if nackErr != nil {
		c.logger.Error("nack rabbitmq delivery", "message_id", delivery.MessageId, "error", nackErr)
	}
}

func declareConsumerTopology(channel *amqp.Channel, config ConsumerConfig) error {
	dlx := config.Exchange + ".dlx"
	deadQueue := config.Queue + ".dead"
	if err := channel.ExchangeDeclare(config.Exchange, "topic", true, false, false, false, nil); err != nil {
		return err
	}
	if err := channel.ExchangeDeclare(dlx, "topic", true, false, false, false, nil); err != nil {
		return err
	}
	if _, err := channel.QueueDeclare(deadQueue, true, false, false, false, nil); err != nil {
		return err
	}
	if err := channel.QueueBind(deadQueue, "#", dlx, false, nil); err != nil {
		return err
	}
	arguments := amqp.Table{"x-dead-letter-exchange": dlx}
	if _, err := channel.QueueDeclare(config.Queue, true, false, false, false, arguments); err != nil {
		return err
	}
	return channel.QueueBind(config.Queue, "work_order.#", config.Exchange, false, nil)
}
