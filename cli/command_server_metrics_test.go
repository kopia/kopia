package cli_test

import (
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/internal/testutil"
	"github.com/kopia/kopia/tests/testenv"
)

const defaultUIUsername = "kopia"

func TestServerMetrics_NoAuth(t *testing.T) {
	env := testenv.NewCLITest(t, testenv.RepoFormatNotImportant, testenv.NewInProcRunner(t))
	env.RunAndExpectSuccess(t, "repo", "create", "filesystem", "--path", env.RepoDir)

	sp := startServerForMetrics(t, env)

	// the HTML UI is enabled by default and its catch-all route must not shadow /metrics.
	code, body := getMetrics(t, sp.BaseURL, "", "")
	require.Equal(t, http.StatusOK, code)
	require.Contains(t, body, "kopia_server_parallel_snapshots")
}

func TestServerMetrics_RequireAuth(t *testing.T) {
	env := testenv.NewCLITest(t, testenv.RepoFormatNotImportant, testenv.NewInProcRunner(t))

	dir := testutil.TempDirectory(t)

	env.RunAndExpectSuccess(t, "repo", "create", "filesystem", "--path", env.RepoDir, "--override-username=test-user", "--override-hostname=test-host")
	env.RunAndExpectSuccess(t, "snap", "create", dir)

	sp := startServerForMetrics(t, env, "--metrics-require-auth")

	code, _ := getMetrics(t, sp.BaseURL, "", "")
	require.Equal(t, http.StatusUnauthorized, code)

	code, _ = getMetrics(t, sp.BaseURL, defaultUIUsername, sp.Password)
	require.Equal(t, http.StatusForbidden, code)

	wantSeries := `kopia_server_source_last_complete_snapshot_end_timestamp_seconds{host="test-host",path="` + dir + `",user="test-user"}`

	require.Eventually(t, func() bool {
		code, body := getMetrics(t, sp.BaseURL, "server-control", sp.ServerControlPassword)

		return code == http.StatusOK && strings.Contains(body, wantSeries)
	}, 15*time.Second, 100*time.Millisecond)
}

func startServerForMetrics(t *testing.T, env *testenv.CLITest, extraArgs ...string) *testutil.ServerParameters {
	t.Helper()

	var sp testutil.ServerParameters

	args := append([]string{
		"server", "start",
		"--insecure",
		"--random-password",
		"--random-server-control-password",
		"--address=127.0.0.1:0",
	}, extraArgs...)

	wait, kill := env.RunAndProcessStderr(t, sp.ProcessOutput, args...)

	t.Cleanup(func() {
		kill()
		wait() //nolint:errcheck
	})

	return &sp
}

func getMetrics(t *testing.T, baseURL, username, password string) (statusCode int, body string) {
	t.Helper()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, baseURL+"/metrics", http.NoBody)
	require.NoError(t, err)

	if username != "" {
		req.SetBasicAuth(username, password)
	}

	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)

	defer resp.Body.Close()

	b, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	return resp.StatusCode, string(b)
}
