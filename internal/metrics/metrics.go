package metrics

import (
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

type Collector struct {
	watchEvents       *prometheus.CounterVec
	reconcileRuns     *prometheus.CounterVec
	reconcileLatency  *prometheus.HistogramVec
	reconcileFresh    *prometheus.GaugeVec
	promotionCmds     *prometheus.CounterVec
	queryProbeStatus  *prometheus.GaugeVec
	queryProbeLatency *prometheus.HistogramVec
	configStaleness   prometheus.Gauge
	knownCounts       *prometheus.GaugeVec
	sqlOpRuns         *prometheus.CounterVec
	sqlOpLatency      *prometheus.HistogramVec
	sqlConnected      prometheus.Gauge
	healthStatus      *prometheus.GaugeVec
	uptimeSeconds     prometheus.Gauge
	modeInfo          *prometheus.GaugeVec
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
			queryProbeLatency: promauto.NewHistogramVec(prometheus.HistogramOpts{
				Name:    "proxysql_agent_query_probe_duration_seconds",
				Help:    "Duration of query probe execution by probe and target.",
				Buckets: prometheus.DefBuckets,
			}, []string{"probe", "target", "result"}),
			configStaleness: promauto.NewGauge(prometheus.GaugeOpts{
				Name: "proxysql_agent_config_staleness_seconds",
				Help: "Seconds since last successful reconcile operation.",
			}),
			knownCounts: promauto.NewGaugeVec(prometheus.GaugeOpts{
				Name: "proxysql_agent_known_objects",
				Help: "Known object counts by type from proxysql-agent state snapshots.",
			}, []string{"kind"}),
			sqlOpRuns: promauto.NewCounterVec(prometheus.CounterOpts{
				Name: "proxysql_agent_sql_operations_total",
				Help: "Total SQL client operations by operation and outcome.",
			}, []string{"operation", "result"}),
			sqlOpLatency: promauto.NewHistogramVec(prometheus.HistogramOpts{
				Name:    "proxysql_agent_sql_operation_duration_seconds",
				Help:    "SQL client operation duration by operation and outcome.",
				Buckets: prometheus.DefBuckets,
			}, []string{"operation", "result"}),
			sqlConnected: promauto.NewGauge(prometheus.GaugeOpts{
				Name: "proxysql_agent_sql_connected",
				Help: "SQL connection state to ProxySQL admin interface (1=connected, 0=disconnected).",
			}),
			healthStatus: promauto.NewGaugeVec(prometheus.GaugeOpts{
				Name: "proxysql_agent_health_status",
				Help: "Latest health/readiness and config staleness status (1=true, 0=false).",
			}, []string{"state"}),
			uptimeSeconds: promauto.NewGauge(prometheus.GaugeOpts{
				Name: "proxysql_agent_uptime_seconds",
				Help: "Process uptime in seconds.",
			}),
			modeInfo: promauto.NewGaugeVec(prometheus.GaugeOpts{
				Name: "proxysql_agent_mode_info",
				Help: "Runtime mode info metric with value 1 for active mode.",
			}, []string{"mode"}),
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

func (m *Collector) ObserveQueryProbe(name, target string, duration time.Duration, success bool) {
	if m == nil {
		return
	}
	result := "error"
	if success {
		result = "success"
	}
	m.queryProbeLatency.WithLabelValues(name, target, result).Observe(duration.Seconds())
}

func (m *Collector) SetConfigStaleness(age time.Duration) {
	if m == nil {
		return
	}
	m.configStaleness.Set(age.Seconds())
}

func (m *Collector) SetKnownCount(kind string, value int) {
	if m == nil {
		return
	}
	m.knownCounts.WithLabelValues(kind).Set(float64(value))
}

func (m *Collector) ObserveSQLOperation(operation string, duration time.Duration, success bool) {
	if m == nil {
		return
	}
	result := "error"
	if success {
		result = "success"
	}
	m.sqlOpRuns.WithLabelValues(operation, result).Inc()
	m.sqlOpLatency.WithLabelValues(operation, result).Observe(duration.Seconds())
}

func (m *Collector) SetSQLConnectionStatus(connected bool) {
	if m == nil {
		return
	}
	value := 0.0
	if connected {
		value = 1.0
	}
	m.sqlConnected.Set(value)
}

func (m *Collector) SetHealthStatus(healthy, ready, sqlConnected, configStale, localConsulMaintenance bool) {
	if m == nil {
		return
	}
	m.healthStatus.WithLabelValues("healthy").Set(boolToFloat(healthy))
	m.healthStatus.WithLabelValues("ready").Set(boolToFloat(ready))
	m.healthStatus.WithLabelValues("sql_connected").Set(boolToFloat(sqlConnected))
	m.healthStatus.WithLabelValues("config_stale").Set(boolToFloat(configStale))
	m.healthStatus.WithLabelValues("local_consul_maintenance").Set(boolToFloat(localConsulMaintenance))
}

func (m *Collector) SetUptime(mode string, uptime time.Duration) {
	if m == nil {
		return
	}
	m.uptimeSeconds.Set(uptime.Seconds())
	if mode != "" {
		m.modeInfo.WithLabelValues(mode).Set(1)
	}
}

func boolToFloat(value bool) float64 {
	if value {
		return 1
	}
	return 0
}
