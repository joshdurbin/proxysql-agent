package metrics

import (
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

type Collector struct {
	watchEvents      *prometheus.CounterVec
	reconcileRuns    *prometheus.CounterVec
	reconcileLatency *prometheus.HistogramVec
	reconcileFresh   *prometheus.GaugeVec
	promotionCmds    *prometheus.CounterVec
	queryProbeStatus *prometheus.GaugeVec
	configStaleness  prometheus.Gauge
}

var (
	once      sync.Once
	collector *Collector
)

func Global() *Collector {
	once.Do(func() {
		collector = &Collector{
			watchEvents: promauto.NewCounterVec(prometheus.CounterOpts{
				Name: "proxysql_agent_watch_events_total",
				Help: "Total consul watch events processed by type.",
			}, []string{"watch"}),
			reconcileRuns: promauto.NewCounterVec(prometheus.CounterOpts{
				Name: "proxysql_agent_reconcile_runs_total",
				Help: "Total reconcile attempts by component and outcome.",
			}, []string{"component", "result"}),
			reconcileLatency: promauto.NewHistogramVec(prometheus.HistogramOpts{
				Name:    "proxysql_agent_reconcile_duration_seconds",
				Help:    "Reconcile execution duration by component.",
				Buckets: prometheus.DefBuckets,
			}, []string{"component"}),
			reconcileFresh: promauto.NewGaugeVec(prometheus.GaugeOpts{
				Name: "proxysql_agent_last_success_unix_seconds",
				Help: "Unix timestamp of the last successful reconcile by component.",
			}, []string{"component"}),
			promotionCmds: promauto.NewCounterVec(prometheus.CounterOpts{
				Name: "proxysql_agent_promotion_commands_total",
				Help: "Total ProxySQL promotion commands by module, action, and outcome.",
			}, []string{"module", "action", "result"}),
			queryProbeStatus: promauto.NewGaugeVec(prometheus.GaugeOpts{
				Name: "proxysql_agent_query_probe_success",
				Help: "Latest query probe success (1=success, 0=failure).",
			}, []string{"probe", "target"}),
			configStaleness: promauto.NewGauge(prometheus.GaugeOpts{
				Name: "proxysql_agent_config_staleness_seconds",
				Help: "Seconds since last successful reconcile operation.",
			}),
		}
	})
	return collector
}

func (m *Collector) IncWatchEvent(watch string) {
	if m == nil {
		return
	}
	m.watchEvents.WithLabelValues(watch).Inc()
}

func (m *Collector) ObserveReconcile(component string, duration time.Duration, success bool) {
	if m == nil {
		return
	}
	result := "error"
	if success {
		result = "success"
	}
	m.reconcileRuns.WithLabelValues(component, result).Inc()
	m.reconcileLatency.WithLabelValues(component).Observe(duration.Seconds())
	if success {
		m.reconcileFresh.WithLabelValues(component).Set(float64(time.Now().UTC().Unix()))
	}
}

func (m *Collector) ObservePromotion(module, action string, success bool) {
	if m == nil {
		return
	}
	result := "error"
	if success {
		result = "success"
	}
	m.promotionCmds.WithLabelValues(module, action, result).Inc()
}

func (m *Collector) SetQueryProbeStatus(name, target string, success bool) {
	if m == nil {
		return
	}
	value := 0.0
	if success {
		value = 1.0
	}
	m.queryProbeStatus.WithLabelValues(name, target).Set(value)
}

func (m *Collector) SetConfigStaleness(age time.Duration) {
	if m == nil {
		return
	}
	m.configStaleness.Set(age.Seconds())
}
