package reposerver

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/kopia/kopia/internal/grpcapi"
)

const (
	sessionOutcomeOK              = "ok"
	sessionOutcomeAuthFailed      = "auth_failed"
	sessionOutcomeHandshakeFailed = "handshake_failed"
	sessionOutcomeError           = "error"

	requestOutcomeSuccess = "success"
	requestOutcomeError   = "error"
)

//nolint:gochecknoglobals
var (
	grpcActiveSessions = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "kopia_server_grpc_active_sessions",
		Help: "Number of active repository client sessions.",
	})

	grpcSessionsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "kopia_server_grpc_sessions_total",
		Help: "Number of finished repository client sessions, by outcome.",
	}, []string{"outcome"})

	grpcInflightRequests = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "kopia_server_grpc_inflight_requests",
		Help: "Number of repository session requests currently being handled.",
	})

	grpcRequestsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "kopia_server_grpc_requests_total",
		Help: "Number of repository session requests handled, by request type and outcome.",
	}, []string{"type", "outcome"})

	grpcRequestDurationSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "kopia_server_grpc_request_duration_seconds",
		Help:    "Duration of repository session requests, by request type.",
		Buckets: prometheus.DefBuckets,
	}, []string{"type"})
)

// requestTypeName returns a fixed metric label for the request type, so that
// label cardinality stays bounded regardless of client input.
func requestTypeName(req *grpcapi.SessionRequest) string {
	switch req.GetRequest().(type) {
	case *grpcapi.SessionRequest_InitializeSession:
		return "initialize_session"
	case *grpcapi.SessionRequest_GetContentInfo:
		return "get_content_info"
	case *grpcapi.SessionRequest_GetContent:
		return "get_content"
	case *grpcapi.SessionRequest_WriteContent:
		return "write_content"
	case *grpcapi.SessionRequest_Flush:
		return "flush"
	case *grpcapi.SessionRequest_GetManifest:
		return "get_manifest"
	case *grpcapi.SessionRequest_PutManifest:
		return "put_manifest"
	case *grpcapi.SessionRequest_FindManifests:
		return "find_manifests"
	case *grpcapi.SessionRequest_DeleteManifest:
		return "delete_manifest"
	case *grpcapi.SessionRequest_PrefetchContents:
		return "prefetch_contents"
	case *grpcapi.SessionRequest_ApplyRetentionPolicy:
		return "apply_retention_policy"
	case *grpcapi.SessionRequest_SendNotification:
		return "send_notification"
	case *grpcapi.SessionRequest_GetCapacity:
		return "get_capacity"
	default:
		return "unknown"
	}
}
