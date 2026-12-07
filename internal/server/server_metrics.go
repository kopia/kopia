package server

import (
	"context"
	"net/http"
	"time"

	"github.com/gorilla/mux"
	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/kopia/kopia/snapshot"
)

const (
	metricsPath = "/metrics"

	outcomeSuccess    = "success"
	outcomeIncomplete = "incomplete"
	outcomeFailed     = "failed"
	outcomeCanceled   = "canceled"

	// snapshotDurationBucketCount buckets between 1 second and 1 day.
	snapshotDurationBucketCount = 12
	secondsPerDay               = 86400
)

// knownSourceStates lists the states a source manager can be in, so that
// kopia_server_source_state exports a stable set of series per source.
//
//nolint:gochecknoglobals
var knownSourceStates = []string{
	"UNKNOWN",
	"INITIALIZING",
	"IDLE",
	"PENDING",
	"UPLOADING",
	"PAUSED",
	"FAILED",
	"REMOTE",
	"STOPPED",
}

// Event metrics are process-wide so that multiple Server instances in the same
// process (for example in tests) share them without registration conflicts.
//
//nolint:gochecknoglobals
var (
	snapshotRunsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "kopia_server_snapshot_runs_total",
		Help: "Number of snapshot runs performed by the server, by outcome.",
	}, []string{"outcome"})

	snapshotDurationSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "kopia_server_snapshot_duration_seconds",
		Help:    "Duration of snapshot runs performed by the server, by outcome.",
		Buckets: prometheus.ExponentialBucketsRange(1, secondsPerDay, snapshotDurationBucketCount),
	}, []string{"outcome"})

	maintenanceRunsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "kopia_server_maintenance_runs_total",
		Help: "Number of maintenance runs performed by the server, by outcome.",
	}, []string{"outcome"})

	maintenanceDurationSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "kopia_server_maintenance_duration_seconds",
		Help:    "Duration of maintenance runs performed by the server, by outcome.",
		Buckets: prometheus.ExponentialBucketsRange(1, secondsPerDay, snapshotDurationBucketCount),
	}, []string{"outcome"})

	httpRequestsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "kopia_server_http_requests_total",
		Help: "Number of HTTP API requests handled by the server, by route template, method and status code.",
	}, []string{"route", "method", "code"})

	httpRequestDurationSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "kopia_server_http_request_duration_seconds",
		Help:    "Duration of HTTP API requests handled by the server, by route template and method.",
		Buckets: prometheus.DefBuckets,
	}, []string{"route", "method"})
)

//nolint:gochecknoglobals
var (
	sourceLabels = []string{"host", "user", "path"}

	descSourceState = prometheus.NewDesc("kopia_server_source_state",
		"Current state of the snapshot source, 1 for the active state and 0 otherwise.",
		append(sourceLabels[:len(sourceLabels):len(sourceLabels)], "state"), nil)
	descSourcePaused = prometheus.NewDesc("kopia_server_source_paused",
		"Whether scheduled snapshots of the source are paused.",
		sourceLabels, nil)
	descSourceNextSnapshot = prometheus.NewDesc("kopia_server_source_next_snapshot_timestamp_seconds",
		"Time of the next scheduled snapshot of the source.",
		sourceLabels, nil)
	descSourceLastSnapshotStart = prometheus.NewDesc("kopia_server_source_last_snapshot_start_timestamp_seconds",
		"Start time of the most recent snapshot of the source, complete or not.",
		sourceLabels, nil)
	descSourceLastSnapshotEnd = prometheus.NewDesc("kopia_server_source_last_snapshot_end_timestamp_seconds",
		"End time of the most recent snapshot of the source, complete or not.",
		sourceLabels, nil)
	descSourceLastCompleteSnapshotEnd = prometheus.NewDesc("kopia_server_source_last_complete_snapshot_end_timestamp_seconds",
		"End time of the most recent complete snapshot of the source.",
		sourceLabels, nil)
	descSourceLastSnapshotSize = prometheus.NewDesc("kopia_server_source_last_snapshot_size_bytes",
		"Total size of files in the most recent snapshot of the source.",
		sourceLabels, nil)
	descSourceLastSnapshotFiles = prometheus.NewDesc("kopia_server_source_last_snapshot_files",
		"Number of files in the most recent snapshot of the source.",
		sourceLabels, nil)
	descSourceLastSnapshotErrors = prometheus.NewDesc("kopia_server_source_last_snapshot_errors",
		"Number of errors in the most recent snapshot of the source, by kind (fatal or ignored).",
		append(sourceLabels[:len(sourceLabels):len(sourceLabels)], "kind"), nil)
	descSourceLastAttempt = prometheus.NewDesc("kopia_server_source_last_attempt_timestamp_seconds",
		"End time of the most recent snapshot attempt made by this server for the source.",
		sourceLabels, nil)
	descSourceLastAttemptSuccess = prometheus.NewDesc("kopia_server_source_last_attempt_success",
		"Whether the most recent snapshot attempt made by this server for the source succeeded.",
		sourceLabels, nil)

	descParallelSnapshots = prometheus.NewDesc("kopia_server_parallel_snapshots",
		"Number of snapshots currently being uploaded.", nil, nil)
	descMaxParallelSnapshots = prometheus.NewDesc("kopia_server_max_parallel_snapshots",
		"Maximum number of snapshots that can be uploaded in parallel.", nil, nil)

	descMaintenanceNext = prometheus.NewDesc("kopia_server_maintenance_next_timestamp_seconds",
		"Time of the next scheduled maintenance run.", nil, nil)
	descMaintenanceLastRunEnd = prometheus.NewDesc("kopia_server_maintenance_last_run_end_timestamp_seconds",
		"End time of the most recent maintenance run made by this server.", nil, nil)
	descMaintenanceLastRunSuccess = prometheus.NewDesc("kopia_server_maintenance_last_run_success",
		"Whether the most recent maintenance run made by this server succeeded.", nil, nil)
)

func runOutcome(err error, incompleteReason string) string {
	switch {
	case errors.Is(err, context.Canceled):
		return outcomeCanceled
	case err != nil:
		return outcomeFailed
	case incompleteReason != "":
		return outcomeIncomplete
	default:
		return outcomeSuccess
	}
}

func recordSnapshotRun(dur time.Duration, outcome string) {
	snapshotRunsTotal.WithLabelValues(outcome).Inc()
	snapshotDurationSeconds.WithLabelValues(outcome).Observe(dur.Seconds())
}

func recordMaintenanceRun(dur time.Duration, err error) {
	outcome := runOutcome(err, "")

	maintenanceRunsTotal.WithLabelValues(outcome).Inc()
	maintenanceDurationSeconds.WithLabelValues(outcome).Observe(dur.Seconds())
}

// serverCollector exports the current state of the server's source managers
// and maintenance manager, read at scrape time.
type serverCollector struct {
	s *Server
}

// MetricsCollector returns a Prometheus collector that exports the state of
// snapshot sources, parallel uploads and maintenance managed by the server.
// The caller is responsible for registering it.
func (s *Server) MetricsCollector() prometheus.Collector {
	return serverCollector{s}
}

func (serverCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{
		descSourceState,
		descSourcePaused,
		descSourceNextSnapshot,
		descSourceLastSnapshotStart,
		descSourceLastSnapshotEnd,
		descSourceLastCompleteSnapshotEnd,
		descSourceLastSnapshotSize,
		descSourceLastSnapshotFiles,
		descSourceLastSnapshotErrors,
		descSourceLastAttempt,
		descSourceLastAttemptSuccess,
		descParallelSnapshots,
		descMaxParallelSnapshots,
		descMaintenanceNext,
		descMaintenanceLastRunEnd,
		descMaintenanceLastRunSuccess,
	} {
		ch <- d
	}
}

func (c serverCollector) Collect(ch chan<- prometheus.Metric) {
	for src, sm := range c.s.snapshotAllSourceManagers() {
		collectSourceMetrics(ch, src, sm.metricsSnapshot())
	}

	c.s.parallelSnapshotsMutex.Lock()
	current, maxParallel := c.s.currentParallelSnapshots, c.s.maxParallelSnapshots
	c.s.parallelSnapshotsMutex.Unlock()

	ch <- prometheus.MustNewConstMetric(descParallelSnapshots, prometheus.GaugeValue, float64(current))
	ch <- prometheus.MustNewConstMetric(descMaxParallelSnapshots, prometheus.GaugeValue, float64(maxParallel))

	c.s.serverMutex.RLock()
	maint := c.s.maint
	c.s.serverMutex.RUnlock()

	if maint != nil {
		collectMaintenanceMetrics(ch, maint.metricsSnapshot())
	}
}

func collectSourceMetrics(ch chan<- prometheus.Metric, src snapshot.SourceInfo, m sourceMetrics) {
	labels := []string{src.Host, src.UserName, src.Path}

	gauge := func(d *prometheus.Desc, v float64, extraLabels ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, v, append(labels[:len(labels):len(labels)], extraLabels...)...)
	}

	stateKnown := false

	for _, st := range knownSourceStates {
		if st == m.state {
			stateKnown = true
		}

		gauge(descSourceState, boolToFloat(st == m.state), st)
	}

	if !stateKnown {
		gauge(descSourceState, 1, m.state)
	}

	gauge(descSourcePaused, boolToFloat(m.paused))

	if m.nextSnapshotTime != nil {
		gauge(descSourceNextSnapshot, timestampSeconds(*m.nextSnapshotTime))
	}

	if ls := m.lastSnapshot; ls != nil {
		gauge(descSourceLastSnapshotStart, timestampSeconds(ls.StartTime.ToTime()))
		gauge(descSourceLastSnapshotEnd, timestampSeconds(ls.EndTime.ToTime()))

		// the root directory summary covers the whole tree, unlike manifest stats
		// which only count entries processed by the upload that created it.
		if ls.RootEntry != nil && ls.RootEntry.DirSummary != nil {
			ds := ls.RootEntry.DirSummary

			gauge(descSourceLastSnapshotSize, float64(ds.TotalFileSize))
			gauge(descSourceLastSnapshotFiles, float64(ds.TotalFileCount))
			gauge(descSourceLastSnapshotErrors, float64(ds.FatalErrorCount), "fatal")
			gauge(descSourceLastSnapshotErrors, float64(ds.IgnoredErrorCount), "ignored")
		}
	}

	if lcs := m.lastCompleteSnapshot; lcs != nil {
		gauge(descSourceLastCompleteSnapshotEnd, timestampSeconds(lcs.EndTime.ToTime()))
	}

	if !m.lastAttemptEndTime.IsZero() {
		gauge(descSourceLastAttempt, timestampSeconds(m.lastAttemptEndTime))
		gauge(descSourceLastAttemptSuccess, boolToFloat(!m.lastAttemptFailed))
	}
}

func collectMaintenanceMetrics(ch chan<- prometheus.Metric, m maintenanceMetrics) {
	if !m.nextMaintenanceTime.IsZero() {
		ch <- prometheus.MustNewConstMetric(descMaintenanceNext, prometheus.GaugeValue, timestampSeconds(m.nextMaintenanceTime))
	}

	if !m.lastRunEndTime.IsZero() {
		ch <- prometheus.MustNewConstMetric(descMaintenanceLastRunEnd, prometheus.GaugeValue, timestampSeconds(m.lastRunEndTime))
		ch <- prometheus.MustNewConstMetric(descMaintenanceLastRunSuccess, prometheus.GaugeValue, boolToFloat(!m.lastRunFailed))
	}
}

func timestampSeconds(t time.Time) float64 {
	return float64(t.UnixNano()) / float64(time.Second)
}

func boolToFloat(b bool) float64 {
	if b {
		return 1
	}

	return 0
}

// MetricsHandler returns the HTTP handler serving Prometheus metrics from the
// default gatherer. When requireAuth is true, requests must authenticate as the
// server control user.
func (s *Server) MetricsHandler(requireAuth bool) http.Handler {
	h := promhttp.Handler()

	if !requireAuth {
		return h
	}

	return s.requireAuth(csrfTokenNotRequired, func(ctx context.Context, rc requestContext) {
		if !requireServerControlUser(ctx, rc) {
			http.Error(rc.w, "Access denied.\n", http.StatusForbidden)
			return
		}

		h.ServeHTTP(rc.w, rc.req)
	})
}

// InstrumentHTTP adds middleware to the router that records request counts and
// durations, labeled by the matched route template to keep cardinality bounded.
// The metrics endpoint itself is not recorded.
func InstrumentHTTP(m *mux.Router) {
	m.Use(instrumentHTTPMiddleware)
}

func instrumentHTTPMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		route := "unknown"

		if cr := mux.CurrentRoute(r); cr != nil {
			if tmpl, err := cr.GetPathTemplate(); err == nil {
				route = tmpl
			}
		}

		if route == metricsPath {
			next.ServeHTTP(w, r)
			return
		}

		labels := prometheus.Labels{"route": route}

		promhttp.InstrumentHandlerDuration(
			httpRequestDurationSeconds.MustCurryWith(labels),
			promhttp.InstrumentHandlerCounter(httpRequestsTotal.MustCurryWith(labels), next),
		).ServeHTTP(w, r)
	})
}
