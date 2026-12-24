package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/fs"
	"github.com/kopia/kopia/internal/auth"
	"github.com/kopia/kopia/internal/passwordpersist"
	"github.com/kopia/kopia/internal/testlogging"
	"github.com/kopia/kopia/notification/notifydata"
	"github.com/kopia/kopia/snapshot"
)

const (
	testControlUser     = "server-control"
	testControlPassword = "control-password"
	testUIUser          = "ui-user"
	testUIPassword      = "ui-password"
)

func newMetricsTestServer(t *testing.T) *Server {
	t.Helper()

	s, err := New(testlogging.Context(t), &Options{
		PasswordPersist: passwordpersist.File(),
		Authorizer:      auth.LegacyAuthorizer(),
		Authenticator: auth.CombineAuthenticators(
			auth.AuthenticateSingleUser(testControlUser, testControlPassword),
			auth.AuthenticateSingleUser(testUIUser, testUIPassword),
		),
		UIUser:            testUIUser,
		ServerControlUser: testControlUser,
	})
	require.NoError(t, err)

	return s
}

func TestSnapshotRunOutcome(t *testing.T) {
	withSummary := func(ds *fs.DirectorySummary) *notifydata.ManifestWithError {
		return &notifydata.ManifestWithError{
			Manifest: snapshot.Manifest{
				RootEntry: &snapshot.DirEntry{Type: snapshot.EntryTypeDirectory, DirSummary: ds},
			},
		}
	}

	cases := []struct {
		name   string
		err    error
		result *notifydata.ManifestWithError
		want   string
	}{
		{"success", nil, withSummary(&fs.DirectorySummary{}), outcomeSuccess},
		{"no root entry", nil, &notifydata.ManifestWithError{}, outcomeSuccess},
		{"ignored file errors", nil, withSummary(&fs.DirectorySummary{IgnoredErrorCount: 3}), outcomeSuccess},
		{"fatal file errors", nil, withSummary(&fs.DirectorySummary{FatalErrorCount: 1}), outcomeFailed},
		{"incomplete", nil, &notifydata.ManifestWithError{Manifest: snapshot.Manifest{IncompleteReason: "canceled"}}, outcomeIncomplete},
		{"error", errors.New("boom"), &notifydata.ManifestWithError{Error: "boom"}, outcomeFailed},
		{"canceled", errors.Wrap(context.Canceled, "wrapped"), &notifydata.ManifestWithError{Error: "canceled"}, outcomeCanceled},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, snapshotRunOutcome(tc.err, tc.result))
		})
	}
}

func TestErrorOutcome(t *testing.T) {
	require.Equal(t, outcomeSuccess, errorOutcome(nil))
	require.Equal(t, outcomeFailed, errorOutcome(errors.New("boom")))
	require.Equal(t, outcomeCanceled, errorOutcome(errors.Wrap(context.Canceled, "wrapped")))
}

func TestRecordSnapshotRun(t *testing.T) {
	before := promtestutil.ToFloat64(snapshotRunsTotal.WithLabelValues(outcomeFailed))

	recordSnapshotRun(time.Second, outcomeFailed)

	require.InDelta(t, before+1, promtestutil.ToFloat64(snapshotRunsTotal.WithLabelValues(outcomeFailed)), 0)
}

func TestMetricsCollector(t *testing.T) {
	s := newMetricsTestServer(t)

	src := snapshot.SourceInfo{Host: "host1", UserName: "user1", Path: "/data"}
	sm := newSourceManager(src, s, nil)

	start := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	end := start.Add(10 * time.Minute)
	next := end.Add(time.Hour)
	attempt := end.Add(time.Minute)

	man := &snapshot.Manifest{
		Source:    src,
		StartTime: fs.UTCTimestampFromTime(start),
		EndTime:   fs.UTCTimestampFromTime(end),
		RootEntry: &snapshot.DirEntry{
			Type: snapshot.EntryTypeDirectory,
			DirSummary: &fs.DirectorySummary{
				TotalFileSize:     12345,
				TotalFileCount:    67,
				FatalErrorCount:   1,
				IgnoredErrorCount: 2,
			},
		},
	}

	sm.sourceMutex.Lock()
	sm.state = "IDLE"
	sm.lastSnapshot = man
	sm.lastCompleteSnapshot = man
	sm.nextSnapshotTime = &next
	sm.lastAttemptEndTime = attempt
	sm.lastAttemptFailed = true
	sm.sourceMutex.Unlock()

	s.serverMutex.Lock()
	s.sourceManagers[src] = sm
	s.serverMutex.Unlock()

	reg := prometheus.NewPedanticRegistry()
	require.NoError(t, reg.Register(s.MetricsCollector()))

	labels := `host="host1",path="/data",user="user1"`
	expected := `
# HELP kopia_server_source_last_attempt_success Whether the most recent snapshot attempt made by this server for the source did not fail. Canceled snapshots do not count as failures.
# TYPE kopia_server_source_last_attempt_success gauge
kopia_server_source_last_attempt_success{` + labels + `} 0
# HELP kopia_server_source_last_complete_snapshot_end_timestamp_seconds End time of the most recent complete snapshot of the source.
# TYPE kopia_server_source_last_complete_snapshot_end_timestamp_seconds gauge
kopia_server_source_last_complete_snapshot_end_timestamp_seconds{` + labels + `} 1.767323645e+09
# HELP kopia_server_source_last_snapshot_errors Number of errors in the most recent snapshot of the source, by kind (fatal or ignored).
# TYPE kopia_server_source_last_snapshot_errors gauge
kopia_server_source_last_snapshot_errors{host="host1",kind="fatal",path="/data",user="user1"} 1
kopia_server_source_last_snapshot_errors{host="host1",kind="ignored",path="/data",user="user1"} 2
# HELP kopia_server_source_last_snapshot_files Number of files in the most recent snapshot of the source.
# TYPE kopia_server_source_last_snapshot_files gauge
kopia_server_source_last_snapshot_files{` + labels + `} 67
# HELP kopia_server_source_last_snapshot_size_bytes Total size of files in the most recent snapshot of the source.
# TYPE kopia_server_source_last_snapshot_size_bytes gauge
kopia_server_source_last_snapshot_size_bytes{` + labels + `} 12345
# HELP kopia_server_source_next_snapshot_timestamp_seconds Time of the next scheduled snapshot of the source.
# TYPE kopia_server_source_next_snapshot_timestamp_seconds gauge
kopia_server_source_next_snapshot_timestamp_seconds{` + labels + `} 1.767327245e+09
# HELP kopia_server_parallel_snapshots Number of snapshots currently being uploaded.
# TYPE kopia_server_parallel_snapshots gauge
kopia_server_parallel_snapshots 0
`

	require.NoError(t, promtestutil.GatherAndCompare(reg, strings.NewReader(expected),
		"kopia_server_source_last_attempt_success",
		"kopia_server_source_last_complete_snapshot_end_timestamp_seconds",
		"kopia_server_source_last_snapshot_errors",
		"kopia_server_source_last_snapshot_files",
		"kopia_server_source_last_snapshot_size_bytes",
		"kopia_server_source_next_snapshot_timestamp_seconds",
		"kopia_server_parallel_snapshots",
	))

	require.Equal(t, len(knownSourceStates), promtestutil.CollectAndCount(s.MetricsCollector(), "kopia_server_source_state"))

	require.Equal(t, 0, promtestutil.CollectAndCount(s.MetricsCollector(), "kopia_server_maintenance_next_timestamp_seconds"))
}

func TestMetricsCollector_UnknownState(t *testing.T) {
	s := newMetricsTestServer(t)

	src := snapshot.SourceInfo{Host: "host1", UserName: "user1", Path: "/data"}
	sm := newSourceManager(src, s, nil)

	sm.sourceMutex.Lock()
	sm.state = "SOMETHING-NEW"
	sm.sourceMutex.Unlock()

	s.serverMutex.Lock()
	s.sourceManagers[src] = sm
	s.serverMutex.Unlock()

	require.Equal(t, len(knownSourceStates)+1, promtestutil.CollectAndCount(s.MetricsCollector(), "kopia_server_source_state"))
}

func TestMetricsHandler_RequireAuth(t *testing.T) {
	s := newMetricsTestServer(t)

	cases := []struct {
		name     string
		user     string
		password string
		want     int
	}{
		{"no credentials", "", "", http.StatusUnauthorized},
		{"wrong password", testControlUser, "bad", http.StatusUnauthorized},
		{"ui user", testUIUser, testUIPassword, http.StatusForbidden},
		{"server control user", testControlUser, testControlPassword, http.StatusOK},
	}

	h := s.MetricsHandler(true)

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, metricsPath, http.NoBody)
			if tc.user != "" {
				req.SetBasicAuth(tc.user, tc.password)
			}

			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			require.Equal(t, tc.want, rec.Code)
		})
	}
}

func TestMetricsHandler_NoAuth(t *testing.T) {
	s := newMetricsTestServer(t)

	rec := httptest.NewRecorder()
	s.MetricsHandler(false).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, metricsPath, http.NoBody))

	require.Equal(t, http.StatusOK, rec.Code)
}

func TestInstrumentHTTP(t *testing.T) {
	s := newMetricsTestServer(t)

	const route = "/api/v1/test-metrics/{id}"

	m := mux.NewRouter()
	m.HandleFunc(route, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusTeapot)
	}).Methods(http.MethodGet)
	m.Handle(metricsPath, s.MetricsHandler(false))
	InstrumentHTTP(m)

	counter := httpRequestsTotal.WithLabelValues(route, "get", "418")
	before := promtestutil.ToFloat64(counter)

	for _, id := range []string{"a", "b", "c"} {
		rec := httptest.NewRecorder()
		m.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/test-metrics/"+id, http.NoBody))
		require.Equal(t, http.StatusTeapot, rec.Code)
	}

	require.InDelta(t, before+3, promtestutil.ToFloat64(counter), 0)

	m.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, metricsPath, http.NoBody))
	require.False(t, httpRequestsTotal.DeleteLabelValues(metricsPath, "get", "200"), "metrics endpoint should not be recorded")
}
