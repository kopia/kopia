package server

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/internal/repotesting"
	"github.com/kopia/kopia/internal/testutil"
	"github.com/kopia/kopia/internal/uitask"
	"github.com/kopia/kopia/notification/notifydata"
	"github.com/kopia/kopia/snapshot"
)

func TestSourceManager_SnapshotOutcomeMetrics(t *testing.T) {
	cases := []struct {
		name        string
		sourcePath  func(t *testing.T) string
		wantOutcome string
		wantFailed  bool
	}{
		{
			name: "success",
			sourcePath: func(t *testing.T) string {
				t.Helper()

				dir := testutil.TempDirectory(t)
				require.NoError(t, os.WriteFile(filepath.Join(dir, "file"), []byte("data"), 0o600))

				return dir
			},
			wantOutcome: outcomeSuccess,
		},
		{
			name: "missing source path",
			sourcePath: func(t *testing.T) string {
				t.Helper()

				return filepath.Join(testutil.TempDirectory(t), "does-not-exist")
			},
			wantOutcome: outcomeFailed,
			wantFailed:  true,
		},
		{
			name: "unreadable file",
			sourcePath: func(t *testing.T) string {
				t.Helper()

				if runtime.GOOS == "windows" || os.Geteuid() == 0 {
					t.Skip("file permissions cannot make a file unreadable")
				}

				dir := testutil.TempDirectory(t)
				f := filepath.Join(dir, "unreadable")

				require.NoError(t, os.WriteFile(f, []byte("data"), 0o600))
				require.NoError(t, os.Chmod(f, 0))
				t.Cleanup(func() { os.Chmod(f, 0o600) }) //nolint:errcheck

				return dir
			},
			wantOutcome: outcomeFailed,
			wantFailed:  true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, env := repotesting.NewEnvironment(t, repotesting.FormatNotImportant)
			s := newMetricsTestServer(t)

			co := env.Repository.ClientOptions()
			src := snapshot.SourceInfo{Host: co.Hostname, UserName: co.Username, Path: tc.sourcePath(t)}
			sm := newSourceManager(src, s, env.Repository)

			runs := snapshotRunsTotal.WithLabelValues(tc.wantOutcome)
			runsBefore := promtestutil.ToFloat64(runs)

			sm.start(ctx, true)
			t.Cleanup(func() {
				sm.stop(ctx)
				sm.waitUntilStopped()
			})

			sm.scheduleSnapshotNow()

			require.Eventually(t, func() bool {
				return !sm.metricsSnapshot().lastAttemptEndTime.IsZero()
			}, 30*time.Second, 10*time.Millisecond)

			require.Equal(t, tc.wantFailed, sm.metricsSnapshot().lastAttemptFailed)
			require.InDelta(t, runsBefore+1, promtestutil.ToFloat64(runs), 0)
		})
	}
}

type fixedOutcomeServer struct {
	outcome string
}

func (f fixedOutcomeServer) runSnapshotTask(context.Context, snapshot.SourceInfo, func(context.Context, uitask.Controller, *notifydata.ManifestWithError) error) (string, error) {
	return f.outcome, nil
}

func (fixedOutcomeServer) refreshScheduler(string) {}

func TestSourceManager_LastAttemptFailedOnlyOnFailure(t *testing.T) {
	cases := []struct {
		outcome    string
		wantFailed bool
	}{
		{outcomeSuccess, false},
		{outcomeIncomplete, false},
		{outcomeCanceled, false},
		{outcomeFailed, true},
	}

	for _, tc := range cases {
		t.Run(tc.outcome, func(t *testing.T) {
			ctx, env := repotesting.NewEnvironment(t, repotesting.FormatNotImportant)

			co := env.Repository.ClientOptions()
			src := snapshot.SourceInfo{Host: co.Hostname, UserName: co.Username, Path: testutil.TempDirectory(t)}
			sm := newSourceManager(src, newMetricsTestServer(t), env.Repository)
			sm.server = fixedOutcomeServer{tc.outcome}

			sm.start(ctx, true)
			t.Cleanup(func() {
				sm.stop(ctx)
				sm.waitUntilStopped()
			})

			sm.scheduleSnapshotNow()

			require.Eventually(t, func() bool {
				return !sm.metricsSnapshot().lastAttemptEndTime.IsZero()
			}, 30*time.Second, 10*time.Millisecond)

			require.Equal(t, tc.wantFailed, sm.metricsSnapshot().lastAttemptFailed)
		})
	}
}
