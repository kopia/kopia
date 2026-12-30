package cli_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/cli"
	"github.com/kopia/kopia/internal/testutil"
	"github.com/kopia/kopia/tests/testenv"
)

func TestSnapshotMigrateWithOSSnapshotPolicy(t *testing.T) {
	t.Parallel()

	runner := testenv.NewInProcRunner(t)

	srcEnv := testenv.NewCLITest(t, testenv.RepoFormatNotImportant, runner)
	defer srcEnv.RunAndExpectSuccess(t, "repo", "disconnect")

	srcDir := testutil.TempDirectory(t)
	require.NoError(t, os.WriteFile(filepath.Join(srcDir, "sample.txt"), []byte("data"), 0o600))

	srcEnv.RunAndExpectSuccess(t, "repo", "create", "filesystem", "--path", srcEnv.RepoDir)
	srcEnv.RunAndExpectSuccess(t, "snapshot", "create", srcDir)

	dstEnv := testenv.NewCLITest(t, testenv.RepoFormatNotImportant, runner)
	defer dstEnv.RunAndExpectSuccess(t, "repo", "disconnect")

	dstEnv.RunAndExpectSuccess(t, "repo", "create", "filesystem", "--path", dstEnv.RepoDir)
	dstEnv.RunAndExpectSuccess(t, "policy", "set", "--global", "--enable-volume-shadow-copy=always")

	// Migrating when destination policy enables OS snapshots (Volume Shadow Copy = always)
	// must ignore OS snapshots and succeed without "not a local filesystem" errors.
	dstEnv.RunAndExpectSuccess(t,
		"snapshot", "migrate",
		"--source-config", filepath.Join(srcEnv.ConfigDir, ".kopia.config"),
		"--all",
		"--no-policies",
	)

	var manifests []cli.SnapshotManifest

	testutil.MustParseJSONLines(t, dstEnv.RunAndExpectSuccess(t, "snapshot", "list", "-a", srcDir, "--json"), &manifests)
	require.Len(t, manifests, 1)

	lines := dstEnv.RunAndExpectSuccess(t, "ls", manifests[0].RootObjectID().String())
	require.Contains(t, lines, "sample.txt")

	// Ensure destination policy was preserved.
	policyLines := compressSpaces(dstEnv.RunAndExpectSuccess(t, "policy", "show", "--global"))
	require.Contains(t, policyLines, " Volume Shadow Copy: always (defined for this target)")
}
