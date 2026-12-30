package cli_test

import (
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/cli"
	"github.com/kopia/kopia/internal/testutil"
	"github.com/kopia/kopia/tests/testenv"
)

func mustWriteFileWithFixedMetadata(t *testing.T, filename string, data []byte, modTime time.Time) {
	t.Helper()

	require.NoError(t, os.MkdirAll(filepath.Dir(filename), 0o755))
	require.NoError(t, os.WriteFile(filename, data, 0o600))
	require.NoError(t, os.Chmod(filename, 0o644))
	require.NoError(t, os.Chtimes(filename, modTime, modTime))
}

func mustRestoreAndReadFile(t *testing.T, env *testenv.CLITest, rootObjectID, relPath string) string {
	t.Helper()

	restoreDir := testutil.TempDirectory(t)
	env.RunAndExpectSuccess(t, "snapshot", "restore", rootObjectID, restoreDir)

	b, err := os.ReadFile(filepath.Join(restoreDir, relPath))
	require.NoError(t, err)

	return string(b)
}

func mustListSortedSnapshots(t *testing.T, env *testenv.CLITest, sourceDir string) []*cli.SnapshotManifest {
	t.Helper()

	var manifests []*cli.SnapshotManifest

	testutil.MustParseJSONLines(t, env.RunAndExpectSuccess(t, "snapshot", "list", "-a", sourceDir, "--json"), &manifests)

	sort.Slice(manifests, func(i, j int) bool {
		return manifests[i].StartTime.Before(manifests[j].StartTime)
	})

	return manifests
}

func TestSnapshotMigrateLatestOnlySameMetadataContentChange(t *testing.T) {
	t.Parallel()

	runner := testenv.NewInProcRunner(t)
	srcEnv := testenv.NewCLITest(t, testenv.RepoFormatNotImportant, runner)
	defer srcEnv.RunAndExpectSuccess(t, "repo", "disconnect")

	dstEnv := testenv.NewCLITest(t, testenv.RepoFormatNotImportant, runner)
	defer dstEnv.RunAndExpectSuccess(t, "repo", "disconnect")

	srcEnv.RunAndExpectSuccess(t, "repo", "create", "filesystem", "--path", srcEnv.RepoDir)
	dstEnv.RunAndExpectSuccess(t, "repo", "create", "filesystem", "--path", dstEnv.RepoDir)

	srcDir := testutil.TempDirectory(t)
	fixedTime := time.Date(2024, time.January, 15, 12, 0, 0, 0, time.UTC)

	filePath := filepath.Join(srcDir, "file.txt")
	nestedPath := filepath.Join(srcDir, "sub", "nested.txt")
	unchangedPath := filepath.Join(srcDir, "unchanged.txt")

	mustWriteFileWithFixedMetadata(t, filePath, []byte("version 1"), fixedTime)
	mustWriteFileWithFixedMetadata(t, nestedPath, []byte("nested v1"), fixedTime)
	mustWriteFileWithFixedMetadata(t, unchangedPath, []byte("stay same"), fixedTime)

	// s1: version 1
	srcEnv.RunAndExpectSuccess(t, "snapshot", "create", srcDir)

	srcConfig := filepath.Join(srcEnv.ConfigDir, ".kopia.config")

	// Migrate s1 to destination.
	dstEnv.RunAndExpectSuccess(t, "snapshot", "migrate", "--source-config", srcConfig, "--all", "--latest-only")

	// s2: intermediate snapshot without the replaced files.
	require.NoError(t, os.Remove(filePath))
	require.NoError(t, os.Remove(nestedPath))
	srcEnv.RunAndExpectSuccess(t, "snapshot", "create", srcDir)

	// s3: recreate files with different contents but identical size, mtime, mode, and owner.
	mustWriteFileWithFixedMetadata(t, filePath, []byte("version 2"), fixedTime)
	mustWriteFileWithFixedMetadata(t, nestedPath, []byte("nested v2"), fixedTime)
	srcEnv.RunAndExpectSuccess(t, "snapshot", "create", srcDir)

	// Migrate latest only (skips s2, migrates s3).
	dstEnv.RunAndExpectSuccess(t, "snapshot", "migrate", "--source-config", srcConfig, "--all", "--latest-only")
	dstEnv.RunAndExpectSuccess(t, "snapshot", "verify", "--verify-files-percent=100")

	destSnaps := mustListSortedSnapshots(t, dstEnv, srcDir)
	require.Len(t, destSnaps, 2)

	// s1 in destination still has version 1.
	require.Equal(t, "version 1", mustRestoreAndReadFile(t, dstEnv, destSnaps[0].RootObjectID().String(), "file.txt"))
	require.Equal(t, "nested v1", mustRestoreAndReadFile(t, dstEnv, destSnaps[0].RootObjectID().String(), filepath.Join("sub", "nested.txt")))
	require.Equal(t, "stay same", mustRestoreAndReadFile(t, dstEnv, destSnaps[0].RootObjectID().String(), "unchanged.txt"))

	// s3 in destination MUST have version 2, NOT version 1!
	require.Equal(t, "version 2", mustRestoreAndReadFile(t, dstEnv, destSnaps[1].RootObjectID().String(), "file.txt"))
	require.Equal(t, "nested v2", mustRestoreAndReadFile(t, dstEnv, destSnaps[1].RootObjectID().String(), filepath.Join("sub", "nested.txt")))
	require.Equal(t, "stay same", mustRestoreAndReadFile(t, dstEnv, destSnaps[1].RootObjectID().String(), "unchanged.txt"))

	// Unchanged file with identical source ObjectID should still be reused from cache.
	require.Equal(t, int32(1), destSnaps[1].Stats.CachedFiles)
	require.Equal(t, int32(2), destSnaps[1].Stats.NonCachedFiles)
}

func TestSnapshotMigrateAllExpiredIntermediateSameMetadata(t *testing.T) {
	t.Parallel()

	runner := testenv.NewInProcRunner(t)
	srcEnv := testenv.NewCLITest(t, testenv.RepoFormatNotImportant, runner)
	defer srcEnv.RunAndExpectSuccess(t, "repo", "disconnect")

	dstEnv := testenv.NewCLITest(t, testenv.RepoFormatNotImportant, runner)
	defer dstEnv.RunAndExpectSuccess(t, "repo", "disconnect")

	srcEnv.RunAndExpectSuccess(t, "repo", "create", "filesystem", "--path", srcEnv.RepoDir)
	dstEnv.RunAndExpectSuccess(t, "repo", "create", "filesystem", "--path", dstEnv.RepoDir)

	srcDir := testutil.TempDirectory(t)
	fixedTime := time.Date(2024, time.January, 15, 12, 0, 0, 0, time.UTC)

	filePath := filepath.Join(srcDir, "file.txt")
	unchangedPath := filepath.Join(srcDir, "unchanged.txt")

	mustWriteFileWithFixedMetadata(t, filePath, []byte("version 1"), fixedTime)
	mustWriteFileWithFixedMetadata(t, unchangedPath, []byte("stay same"), fixedTime)

	// s1: version 1
	srcEnv.RunAndExpectSuccess(t, "snapshot", "create", srcDir)

	srcConfig := filepath.Join(srcEnv.ConfigDir, ".kopia.config")

	// Initial migration of s1.
	dstEnv.RunAndExpectSuccess(t, "snapshot", "migrate", "--source-config", srcConfig, "--all")

	// s2: intermediate snapshot without file.txt.
	require.NoError(t, os.Remove(filePath))

	var s2 cli.SnapshotManifest

	testutil.MustParseJSONLines(t, srcEnv.RunAndExpectSuccess(t, "snapshot", "create", srcDir, "--json"), &s2)

	// s3 and s4: version 2 with identical size, mtime, mode, and owner as s1.
	mustWriteFileWithFixedMetadata(t, filePath, []byte("version 2"), fixedTime)
	srcEnv.RunAndExpectSuccess(t, "snapshot", "create", srcDir)
	srcEnv.RunAndExpectSuccess(t, "snapshot", "create", srcDir)

	// Expire / delete intermediate snapshot s2 in source repository.
	srcEnv.RunAndExpectSuccess(t, "snapshot", "delete", string(s2.ID), "--delete")

	// Migrate all remaining snapshots from source to destination.
	dstEnv.RunAndExpectSuccess(t, "snapshot", "migrate", "--source-config", srcConfig, "--all")
	dstEnv.RunAndExpectSuccess(t, "snapshot", "verify", "--verify-files-percent=100")

	destSnaps := mustListSortedSnapshots(t, dstEnv, srcDir)
	require.Len(t, destSnaps, 3)

	// s1 retains version 1; both s3 and s4 MUST have version 2.
	require.Equal(t, "version 1", mustRestoreAndReadFile(t, dstEnv, destSnaps[0].RootObjectID().String(), "file.txt"))
	require.Equal(t, "version 2", mustRestoreAndReadFile(t, dstEnv, destSnaps[1].RootObjectID().String(), "file.txt"))
	require.Equal(t, "version 2", mustRestoreAndReadFile(t, dstEnv, destSnaps[2].RootObjectID().String(), "file.txt"))

	// s3 reuses unchanged.txt (1 cached) and uploads file.txt (1 non-cached).
	require.Equal(t, int32(1), destSnaps[1].Stats.CachedFiles)
	require.Equal(t, int32(1), destSnaps[1].Stats.NonCachedFiles)

	// s4 has exact same source ObjectIDs as s3, so both files are cached!
	require.Equal(t, int32(2), destSnaps[2].Stats.CachedFiles)
	require.Zero(t, destSnaps[2].Stats.NonCachedFiles)
}

func TestSnapshotMigrateDeletedPreviousSourceSnapshot(t *testing.T) {
	t.Parallel()

	runner := testenv.NewInProcRunner(t)
	srcEnv := testenv.NewCLITest(t, testenv.RepoFormatNotImportant, runner)
	defer srcEnv.RunAndExpectSuccess(t, "repo", "disconnect")

	dstEnv := testenv.NewCLITest(t, testenv.RepoFormatNotImportant, runner)
	defer dstEnv.RunAndExpectSuccess(t, "repo", "disconnect")

	srcEnv.RunAndExpectSuccess(t, "repo", "create", "filesystem", "--path", srcEnv.RepoDir)
	dstEnv.RunAndExpectSuccess(t, "repo", "create", "filesystem", "--path", dstEnv.RepoDir)

	srcDir := testutil.TempDirectory(t)
	fixedTime := time.Date(2024, time.January, 15, 12, 0, 0, 0, time.UTC)

	filePath := filepath.Join(srcDir, "file.txt")
	unchangedPath := filepath.Join(srcDir, "unchanged.txt")

	mustWriteFileWithFixedMetadata(t, filePath, []byte("version 1"), fixedTime)
	mustWriteFileWithFixedMetadata(t, unchangedPath, []byte("stay same"), fixedTime)

	// s1: version 1
	var s1 cli.SnapshotManifest

	testutil.MustParseJSONLines(t, srcEnv.RunAndExpectSuccess(t, "snapshot", "create", srcDir, "--json"), &s1)

	srcConfig := filepath.Join(srcEnv.ConfigDir, ".kopia.config")

	// Migrate s1 to destination.
	dstEnv.RunAndExpectSuccess(t, "snapshot", "migrate", "--source-config", srcConfig, "--all")

	// s2: intermediate snapshot without file.txt.
	require.NoError(t, os.Remove(filePath))

	var s2 cli.SnapshotManifest

	testutil.MustParseJSONLines(t, srcEnv.RunAndExpectSuccess(t, "snapshot", "create", srcDir, "--json"), &s2)

	// s3: version 2 with identical metadata to s1.
	mustWriteFileWithFixedMetadata(t, filePath, []byte("version 2"), fixedTime)
	srcEnv.RunAndExpectSuccess(t, "snapshot", "create", srcDir)

	// Delete BOTH s1 and s2 from source repo so destination's previous snapshot s1
	// is no longer present in the source repository.
	srcEnv.RunAndExpectSuccess(t, "snapshot", "delete", string(s1.ID), "--delete")
	srcEnv.RunAndExpectSuccess(t, "snapshot", "delete", string(s2.ID), "--delete")

	// Migrate s3. Destination cannot verify s1's source ObjectIDs, so it MUST NOT reuse s1's entries.
	dstEnv.RunAndExpectSuccess(t, "snapshot", "migrate", "--source-config", srcConfig, "--all")
	dstEnv.RunAndExpectSuccess(t, "snapshot", "verify", "--verify-files-percent=100")

	destSnaps := mustListSortedSnapshots(t, dstEnv, srcDir)
	require.Len(t, destSnaps, 2)

	require.Equal(t, "version 1", mustRestoreAndReadFile(t, dstEnv, destSnaps[0].RootObjectID().String(), "file.txt"))
	require.Equal(t, "version 2", mustRestoreAndReadFile(t, dstEnv, destSnaps[1].RootObjectID().String(), "file.txt"))
	require.Equal(t, "stay same", mustRestoreAndReadFile(t, dstEnv, destSnaps[1].RootObjectID().String(), "unchanged.txt"))

	// Without a matching source snapshot in sourceRepo, no entries from s1 may be blindly reused.
	require.Zero(t, destSnaps[1].Stats.CachedFiles)
	require.Equal(t, int32(2), destSnaps[1].Stats.NonCachedFiles)
}

func TestSnapshotMigrateParallelSameMetadata(t *testing.T) {
	t.Parallel()

	runner := testenv.NewInProcRunner(t)
	srcEnv := testenv.NewCLITest(t, testenv.RepoFormatNotImportant, runner)
	defer srcEnv.RunAndExpectSuccess(t, "repo", "disconnect")

	dstEnv := testenv.NewCLITest(t, testenv.RepoFormatNotImportant, runner)
	defer dstEnv.RunAndExpectSuccess(t, "repo", "disconnect")

	srcEnv.RunAndExpectSuccess(t, "repo", "create", "filesystem", "--path", srcEnv.RepoDir)
	dstEnv.RunAndExpectSuccess(t, "repo", "create", "filesystem", "--path", dstEnv.RepoDir)

	fixedTime := time.Date(2024, time.January, 15, 12, 0, 0, 0, time.UTC)

	const numSources = 4

	srcDirs := make([]string, numSources)

	for i := range numSources {
		dir := testutil.TempDirectory(t)
		srcDirs[i] = dir
		mustWriteFileWithFixedMetadata(t, filepath.Join(dir, "file.txt"), []byte("version 1"), fixedTime)
		mustWriteFileWithFixedMetadata(t, filepath.Join(dir, "unchanged.txt"), []byte("stay same"), fixedTime)
		srcEnv.RunAndExpectSuccess(t, "snapshot", "create", dir)
	}

	srcConfig := filepath.Join(srcEnv.ConfigDir, ".kopia.config")
	dstEnv.RunAndExpectSuccess(t, "snapshot", "migrate", "--source-config", srcConfig, "--all", "--parallel=4")

	for _, dir := range srcDirs {
		filePath := filepath.Join(dir, "file.txt")
		require.NoError(t, os.Remove(filePath))
		srcEnv.RunAndExpectSuccess(t, "snapshot", "create", dir)

		mustWriteFileWithFixedMetadata(t, filePath, []byte("version 2"), fixedTime)
		srcEnv.RunAndExpectSuccess(t, "snapshot", "create", dir)
	}

	dstEnv.RunAndExpectSuccess(t, "snapshot", "migrate", "--source-config", srcConfig, "--all", "--latest-only", "--parallel=4")
	dstEnv.RunAndExpectSuccess(t, "snapshot", "verify", "--verify-files-percent=100")

	for _, dir := range srcDirs {
		destSnaps := mustListSortedSnapshots(t, dstEnv, dir)
		require.Len(t, destSnaps, 2)
		require.Equal(t, "version 1", mustRestoreAndReadFile(t, dstEnv, destSnaps[0].RootObjectID().String(), "file.txt"))
		require.Equal(t, "version 2", mustRestoreAndReadFile(t, dstEnv, destSnaps[1].RootObjectID().String(), "file.txt"))
		require.Equal(t, int32(1), destSnaps[1].Stats.CachedFiles)
		require.Equal(t, int32(1), destSnaps[1].Stats.NonCachedFiles)
	}
}

func TestSnapshotMigrateSymlinkSameMetadataTargetChange(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlinks require elevated privileges on Windows")
	}

	t.Parallel()

	runner := testenv.NewInProcRunner(t)
	srcEnv := testenv.NewCLITest(t, testenv.RepoFormatNotImportant, runner)
	defer srcEnv.RunAndExpectSuccess(t, "repo", "disconnect")

	dstEnv := testenv.NewCLITest(t, testenv.RepoFormatNotImportant, runner)
	defer dstEnv.RunAndExpectSuccess(t, "repo", "disconnect")

	srcEnv.RunAndExpectSuccess(t, "repo", "create", "filesystem", "--path", srcEnv.RepoDir)
	dstEnv.RunAndExpectSuccess(t, "repo", "create", "filesystem", "--path", dstEnv.RepoDir)

	srcDir := testutil.TempDirectory(t)
	linkPath := filepath.Join(srcDir, "link")
	unchangedLink := filepath.Join(srcDir, "same_link")

	require.NoError(t, os.Symlink("target1", linkPath))
	require.NoError(t, os.Symlink("constant", unchangedLink))

	// s1
	srcEnv.RunAndExpectSuccess(t, "snapshot", "create", srcDir)

	srcConfig := filepath.Join(srcEnv.ConfigDir, ".kopia.config")
	dstEnv.RunAndExpectSuccess(t, "snapshot", "migrate", "--source-config", srcConfig, "--all", "--latest-only")

	// s2: delete link
	require.NoError(t, os.Remove(linkPath))
	srcEnv.RunAndExpectSuccess(t, "snapshot", "create", srcDir)

	// s3: recreate link with same-length target ("target2")
	require.NoError(t, os.Symlink("target2", linkPath))
	srcEnv.RunAndExpectSuccess(t, "snapshot", "create", srcDir)

	dstEnv.RunAndExpectSuccess(t, "snapshot", "migrate", "--source-config", srcConfig, "--all", "--latest-only")

	destSnaps := mustListSortedSnapshots(t, dstEnv, srcDir)
	require.Len(t, destSnaps, 2)

	restoreDir := testutil.TempDirectory(t)
	dstEnv.RunAndExpectSuccess(t, "snapshot", "restore", destSnaps[1].RootObjectID().String(), restoreDir)

	target, err := os.Readlink(filepath.Join(restoreDir, "link"))
	require.NoError(t, err)
	require.Equal(t, "target2", target)

	sameTarget, err := os.Readlink(filepath.Join(restoreDir, "same_link"))
	require.NoError(t, err)
	require.Equal(t, "constant", sameTarget)
}
