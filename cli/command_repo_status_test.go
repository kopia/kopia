package cli_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/cli"
	"github.com/kopia/kopia/internal/testutil"
	"github.com/kopia/kopia/repo/blob/filesystem"
	"github.com/kopia/kopia/tests/testenv"
)

func TestRepoStatusJSON(t *testing.T) {
	t.Parallel()

	e := testenv.NewCLITest(t, testenv.RepoFormatNotImportant, testenv.NewInProcRunner(t))

	var rs cli.RepositoryStatus

	e.RunAndExpectSuccess(t, "repo", "create", "filesystem", "--path", e.RepoDir)
	defer e.RunAndExpectSuccess(t, "repo", "disconnect")

	e.RunAndExpectSuccess(t, "repo", "status")
	testutil.MustParseJSONLines(t, e.RunAndExpectSuccess(t, "repo", "status", "--json"), &rs)
}

func TestRepoStatusFilesystemOwner(t *testing.T) {
	t.Parallel()

	e := testenv.NewCLITest(t, testenv.RepoFormatNotImportant, testenv.NewInProcRunner(t))

	e.RunAndExpectSuccess(t, "repo", "create", "filesystem", "--path", e.RepoDir, "--owner-uid=1000", "--owner-gid=1001")
	defer e.RunAndExpectSuccess(t, "repo", "disconnect")

	status := strings.Join(e.RunAndExpectSuccess(t, "repo", "status"), "\n")
	require.Contains(t, status, `"uid": 1000`)
	require.Contains(t, status, `"gid": 1001`)

	var rs cli.RepositoryStatus

	testutil.MustParseJSONLines(t, e.RunAndExpectSuccess(t, "repo", "status", "--json"), &rs)

	config, ok := rs.Storage.Config.(*filesystem.Options)
	require.True(t, ok)
	require.Equal(t, 1000, *config.FileUID)
	require.Equal(t, 1001, *config.FileGID)
}
