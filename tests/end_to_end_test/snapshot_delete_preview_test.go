package endtoend_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/tests/clitestutil"
	"github.com/kopia/kopia/tests/testenv"
)

func TestSnapshotDeletePreviewDoesNotRunMaintenance(t *testing.T) {
	t.Parallel()

	runner := testenv.NewInProcRunner(t)
	e := testenv.NewCLITest(t, testenv.RepoFormatNotImportant, runner)
	e.RunAndExpectSuccess(t, "repo", "create", "filesystem", "--path", e.RepoDir)
	defer e.RunAndExpectSuccess(t, "repo", "disconnect")

	source := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(source, "original"), []byte("synthetic original"), 0o600))
	e.RunAndExpectSuccess(t, "--no-auto-maintenance", "snapshot", "create", source)

	backup := clitestutil.ListSnapshotsAndExpectSuccess(t, e, source)
	require.Len(t, backup, 1)
	require.Len(t, backup[0].Snapshots, 1)
	id := backup[0].Snapshots[0].SnapshotID

	before := e.RunAndExpectSuccess(t, "maintenance", "info", "--json")
	e.RunAndExpectSuccess(t, "snapshot", "delete", "--all-snapshots-for-source", source)
	after := e.RunAndExpectSuccess(t, "maintenance", "info", "--json")
	require.Equal(t, before, after, "preview unexpectedly changed the maintenance schedule")
	require.Equal(t, id, clitestutil.ListSnapshotsAndExpectSuccess(t, e, source)[0].Snapshots[0].SnapshotID)
}
