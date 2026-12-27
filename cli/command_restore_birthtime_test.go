package cli_test

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/fs"
	"github.com/kopia/kopia/fs/localfs"
	"github.com/kopia/kopia/tests/clitestutil"
	"github.com/kopia/kopia/tests/testenv"
)

func birthTimeOf(t *testing.T, path string) time.Time {
	t.Helper()

	e, err := localfs.NewEntry(path)
	require.NoError(t, err)

	return fs.GetBirthTime(e)
}

func TestRestoreSkipBirthTime(t *testing.T) {
	t.Parallel()

	if runtime.GOOS != "windows" && runtime.GOOS != "darwin" {
		t.Skip("birth time cannot be restored on this platform")
	}

	runner := testenv.NewInProcRunner(t)
	env := testenv.NewCLITest(t, testenv.RepoFormatNotImportant, runner)

	source := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(source, "f.txt"), []byte("data"), 0o600))

	original := birthTimeOf(t, filepath.Join(source, "f.txt"))

	env.RunAndExpectSuccess(t, "repo", "create", "filesystem", "--path", env.RepoDir)

	defer env.RunAndExpectSuccess(t, "repo", "disconnect")

	env.RunAndExpectSuccess(t, "policy", "set", "--global", "--preserve-birth-time=true")
	env.RunAndExpectSuccess(t, "snapshot", "create", source)

	// make sure a freshly created file cannot share the original birth time
	time.Sleep(100 * time.Millisecond)

	rootID := clitestutil.ListSnapshotsAndExpectSuccess(t, env)[0].Snapshots[0].ObjectID

	restored := filepath.Join(t.TempDir(), "out")
	env.RunAndExpectSuccess(t, "snapshot", "restore", rootID, restored)
	require.True(t, original.Equal(birthTimeOf(t, filepath.Join(restored, "f.txt"))))

	skipped := filepath.Join(t.TempDir(), "out")
	env.RunAndExpectSuccess(t, "snapshot", "restore", "--skip-birth-time", rootID, skipped)
	require.False(t, original.Equal(birthTimeOf(t, filepath.Join(skipped, "f.txt"))))
}
