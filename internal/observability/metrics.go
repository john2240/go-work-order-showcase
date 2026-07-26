package observability

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

type Metrics struct {
	commands        *prometheus.CounterVec
	duration        *prometheus.HistogramVec
	replays         *prometheus.CounterVec
	outboxPublished *prometheus.CounterVec
	outboxFailed    *prometheus.CounterVec
	inboxDuplicates *prometheus.CounterVec
	inboxProcessed  *prometheus.CounterVec
	inboxFailed     *prometheus.CounterVec
	activeWorkers   prometheus.Gauge
}

func NewMetrics(registry *prometheus.Registry) *Metrics {
	metrics := &Metrics{
		commands: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "work_order", Name: "commands_total", Help: "Work-order commands by result.",
		}, []string{"command", "result"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "work_order", Name: "command_duration_seconds", Help: "Work-order command duration.",
			Buckets: prometheus.DefBuckets,
		}, []string{"command"}),
		replays: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "work_order", Name: "idempotency_replays_total", Help: "Idempotent command replays.",
		}, []string{"command"}),
		outboxPublished: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "work_order", Name: "outbox_published_total", Help: "Published outbox events.",
		}, []string{"event_type"}),
		outboxFailed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "work_order", Name: "outbox_failed_total", Help: "Failed outbox publications.",
		}, []string{"event_type"}),
		inboxDuplicates: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "work_order", Name: "inbox_duplicates_total", Help: "Duplicate deliveries absorbed by the inbox.",
		}, []string{"event_type"}),
		inboxProcessed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "work_order", Name: "inbox_processed_total", Help: "Processed inbox events.",
		}, []string{"event_type"}),
		inboxFailed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "work_order", Name: "inbox_failed_total", Help: "Failed inbox processing attempts.",
		}, []string{"event_type"}),
		activeWorkers: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "work_order", Name: "outbox_active_workers", Help: "Active outbox workers.",
		}),
	}
	registry.MustRegister(metrics.commands, metrics.duration, metrics.replays, metrics.outboxPublished, metrics.outboxFailed, metrics.inboxDuplicates, metrics.inboxProcessed, metrics.inboxFailed, metrics.activeWorkers)
	return metrics
}

func (m *Metrics) ObserveCommand(name, result string, elapsed time.Duration) {
	m.commands.WithLabelValues(name, result).Inc()
	m.duration.WithLabelValues(name).Observe(elapsed.Seconds())
}

func (m *Metrics) IdempotencyReplay(command string) { m.replays.WithLabelValues(command).Inc() }
func (m *Metrics) OutboxPublished(eventType string) {
	m.outboxPublished.WithLabelValues(eventType).Inc()
}
func (m *Metrics) OutboxFailed(eventType string) { m.outboxFailed.WithLabelValues(eventType).Inc() }
func (m *Metrics) InboxDuplicate(eventType string) {
	m.inboxDuplicates.WithLabelValues(eventType).Inc()
}
func (m *Metrics) InboxProcessed(eventType string) {
	m.inboxProcessed.WithLabelValues(eventType).Inc()
}
func (m *Metrics) InboxFailed(eventType string) { m.inboxFailed.WithLabelValues(eventType).Inc() }
func (m *Metrics) SetWorkers(active int)        { m.activeWorkers.Set(float64(active)) }
