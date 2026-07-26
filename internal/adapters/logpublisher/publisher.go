package logpublisher

import (
	"context"
	"log/slog"

	"github.com/john2240/go-work-order-showcase/internal/ports"
)

type Publisher struct {
	logger *slog.Logger
}

func New(logger *slog.Logger) *Publisher { return &Publisher{logger: logger} }

func (p *Publisher) Publish(_ context.Context, message ports.OutboxMessage) error {
	p.logger.Info("published domain event", "event_id", message.ID, "event_type", message.Type, "aggregate_id", message.AggregateID, "version", message.AggregateVersion)
	return nil
}

func (p *Publisher) Close() error { return nil }
