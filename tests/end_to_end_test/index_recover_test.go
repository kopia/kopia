package endtoend_test

import (
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kylelemons/godebug/pretty"
	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/tests/clitestutil"
	"github.com/kopia/kopia/tests/testenv"
)

func (s *formatSpecificTestSuite) TestIndexRecover(t *testing.T) {
	t.Parallel()

	runner := testenv.NewInProcRunner(t)
	e := testenv.NewCLITest(t, s.formatFlags, runner)

	e.RunAndExpectSuccess(t, "repo", "create", "filesystem", "--path", e.RepoDir)

	e.RunAndExpectSuccess(t, "snapshot", "create", ".")
	e.RunAndExpectSuccess(t, "snapshot", "list", ".")

	e.RunAndExpectSuccess(t, "snapshot", "create", sharedTestDataDir1)
	e.RunAndExpectSuccess(t, "snapshot", "create", sharedTestDataDir1)

	e.RunAndExpectSuccess(t, "snapshot", "create", sharedTestDataDir2)
	e.RunAndExpectSuccess(t, "snapshot", "create", sharedTestDataDir2)

	sources := clitestutil.ListSnapshotsAndExpectSuccess(t, e)
	if got, want := len(sources), 3; got != want {
		t.Errorf("unexpected number of sources: %v, want %v in %#v", got, want, sources)
	}

	contentsBefore := e.RunAndExpectSuccess(t, "content", "ls")

	lines := e.RunAndVerifyOutputLineCount(t, 6, "index", "ls")
	for _, l := range lines {
		indexFile, _, _ := strings.Cut(l, " ")
		e.RunAndExpectSuccess(t, "blob", "delete", indexFile)
	}

	// clear the cache to get rid of cache of own writes.
	e.RunAndVerifyOutputLineCount(t, 0, "cache", "clear")

	// there should be no index files at this point
	e.RunAndVerifyOutputLineCount(t, 0, "index", "ls")

	// there should be no contents, since there are no indexes to find them
	e.RunAndVerifyOutputLineCount(t, 0, "content", "ls")

	// now recover index from all blocks
	e.RunAndExpectSuccess(t, "index", "recover", "--commit")

	// all recovered index entries are added as index file
	e.RunAndVerifyOutputLineCount(t, 1, "index", "ls")

	contentsAfter := e.RunAndExpectSuccess(t, "content", "ls")
	if d := pretty.Compare(contentsBefore, contentsAfter); d != "" {
		t.Errorf("unexpected block diff after recovery: %v", d)
	}
}

func (s *formatSpecificTestSuite) TestIndexRecoverDeleteIndexesOnCorruptPack(t *testing.T) {
	t.Parallel()

	runner := testenv.NewInProcRunner(t)
	e := testenv.NewCLITest(t, s.formatFlags, runner)

	e.RunAndExpectSuccess(t, "repo", "create", "filesystem", "--path", e.RepoDir)
	e.RunAndExpectSuccess(t, "snapshot", "create", sharedTestDataDir1)
	e.RunAndExpectSuccess(t, "snapshot", "create", sharedTestDataDir2)

	indexesBefore := blobIDsFromLines(e.RunAndExpectSuccess(t, "index", "ls"))
	require.NotEmpty(t, indexesBefore)
	snapshotsBefore := clitestutil.ListSnapshotsAndExpectSuccess(t, e)
	require.Len(t, snapshotsBefore, 2)

	// Truncate one pack blob so recovery fails after reading it.
	packBlobs := blobIDsFromLines(e.RunAndExpectSuccess(t, "blob", "ls", "--prefix=p"))
	require.NotEmpty(t, packBlobs)
	truncateBlobFile(t, e.RepoDir, packBlobs[0])

	e.RunAndExpectFailure(t, "index", "recover", "--delete-indexes", "--commit", "--parallel=1")
	e.RunAndExpectSuccess(t, "cache", "clear")

	indexesAfter := blobIDsFromLines(e.RunAndExpectSuccess(t, "index", "ls"))
	require.Equal(t, indexesBefore, indexesAfter)
	snapshotsAfter := clitestutil.ListSnapshotsAndExpectSuccess(t, e)
	require.Len(t, snapshotsAfter, len(snapshotsBefore))
}

func (s *formatSpecificTestSuite) TestIndexRecoverDeleteIndexesReplacesOldIndexes(t *testing.T) {
	t.Parallel()

	runner := testenv.NewInProcRunner(t)
	e := testenv.NewCLITest(t, s.formatFlags, runner)

	e.RunAndExpectSuccess(t, "repo", "create", "filesystem", "--path", e.RepoDir)
	e.RunAndExpectSuccess(t, "snapshot", "create", sharedTestDataDir1)
	e.RunAndExpectSuccess(t, "snapshot", "create", sharedTestDataDir2)

	indexesBefore := blobIDsFromLines(e.RunAndExpectSuccess(t, "index", "ls"))
	require.NotEmpty(t, indexesBefore)
	contentsBefore := e.RunAndExpectSuccess(t, "content", "ls")

	// With no matching pack prefix, old indexes must stay intact.
	e.RunAndExpectSuccess(t, "index", "recover", "--delete-indexes", "--commit", "--blob-prefixes=nonexistent")
	e.RunAndExpectSuccess(t, "cache", "clear")
	indexesUnchanged := blobIDsFromLines(e.RunAndExpectSuccess(t, "index", "ls"))
	require.Equal(t, indexesBefore, indexesUnchanged)

	e.RunAndExpectSuccess(t, "index", "recover", "--delete-indexes", "--commit")
	e.RunAndExpectSuccess(t, "cache", "clear")

	indexesAfter := blobIDsFromLines(e.RunAndExpectSuccess(t, "index", "ls"))
	require.NotEmpty(t, indexesAfter)

	for _, oldID := range indexesBefore {
		if strings.HasPrefix(oldID, "n") {
			require.NotContains(t, indexesAfter, oldID)
		}
	}

	contentsAfter := e.RunAndExpectSuccess(t, "content", "ls")
	if d := pretty.Compare(contentsBefore, contentsAfter); d != "" {
		t.Errorf("unexpected block diff after recovery: %v", d)
	}
}

func blobIDsFromLines(lines []string) []string {
	ids := make([]string, 0, len(lines))
	for _, l := range lines {
		id, _, _ := strings.Cut(l, " ")
		if id != "" {
			ids = append(ids, id)
		}
	}

	return ids
}

func truncateBlobFile(t *testing.T, repoDir, blobID string) {
	t.Helper()

	var found string

	err := filepath.WalkDir(repoDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		if d.IsDir() {
			return nil
		}

		rel, relErr := filepath.Rel(repoDir, path)
		if relErr != nil {
			return relErr
		}

		reconstructed := strings.TrimSuffix(strings.ReplaceAll(rel, string(filepath.Separator), ""), ".f")
		if reconstructed == blobID {
			found = path
			return fs.SkipAll
		}

		return nil
	})
	require.NoError(t, err)
	require.NotEmpty(t, found, "blob file %s not found under %s", blobID, repoDir)
	require.NoError(t, os.Truncate(found, 1))
}
