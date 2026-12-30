package cli_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/internal/cache"
	"github.com/kopia/kopia/internal/cachedir"
	"github.com/kopia/kopia/internal/gather"
	"github.com/kopia/kopia/internal/testlogging"
	"github.com/kopia/kopia/internal/testutil"
	"github.com/kopia/kopia/repo/blob"
	"github.com/kopia/kopia/tests/testenv"
)

func TestCacheClearPreservesSubdirectories(t *testing.T) {
	ctx := testlogging.Context(t)
	env := testenv.NewCLITest(t, testenv.RepoFormatNotImportant, testenv.NewInProcRunner(t))

	srcDir := testutil.TempDirectory(t)
	require.NoError(t, os.WriteFile(filepath.Join(srcDir, "file.txt"), []byte("hello kopia cache"), 0o600))

	cacheDir := filepath.Join(testutil.TempDirectory(t), "cache")

	env.RunAndExpectSuccess(t, "repo", "create", "filesystem", "--path", env.RepoDir)
	env.RunAndExpectSuccess(t, "cache", "set", "--cache-directory", cacheDir)
	env.RunAndExpectSuccess(t, "snapshot", "create", srcDir)

	_, err := os.Stat(filepath.Join(cacheDir, cachedir.CacheDirMarkerFile))
	require.NoError(t, err, "expected CACHEDIR.TAG to exist before clear")

	// Open active cache storages simulating a long-running process (e.g. kopia server / UI).
	contentsSt, err := cache.NewStorageOrNil(ctx, cacheDir, 10<<20, "contents")
	require.NoError(t, err)

	metadataSt, err := cache.NewStorageOrNil(ctx, cacheDir, 10<<20, "metadata")
	require.NoError(t, err)

	contentID1 := blob.ID("aa11112222333344445555-content")
	metaID1 := blob.ID("bb22223333444455556666-meta")

	require.NoError(t, contentsSt.PutBlob(ctx, contentID1, gather.FromSlice([]byte("c-data")), blob.PutOptions{}))
	require.NoError(t, metadataSt.PutBlob(ctx, metaID1, gather.FromSlice([]byte("m-data")), blob.PutOptions{}))

	// Partial clear of metadata must empty metadata while preserving the directory and leaving contents intact.
	env.RunAndExpectSuccess(t, "cache", "clear", "--partial=metadata")

	var buf gather.WriteBuffer
	defer buf.Close()

	require.ErrorIs(t, metadataSt.GetBlob(ctx, metaID1, 0, -1, &buf), blob.ErrBlobNotFound)

	buf.Reset()
	require.NoError(t, contentsSt.GetBlob(ctx, contentID1, 0, -1, &buf))
	require.Equal(t, []byte("c-data"), buf.ToByteSlice())

	// Active metadata storage must still be able to write after partial clear.
	metaID2 := blob.ID("cc33334444555566667777-meta")
	require.NoError(t, metadataSt.PutBlob(ctx, metaID2, gather.FromSlice([]byte("m-after-partial")), blob.PutOptions{}))

	buf.Reset()
	require.NoError(t, metadataSt.GetBlob(ctx, metaID2, 0, -1, &buf))
	require.Equal(t, []byte("m-after-partial"), buf.ToByteSlice())

	// Full clear must empty all cache subdirectories while preserving them and CACHEDIR.TAG.
	env.RunAndExpectSuccess(t, "cache", "clear")

	_, err = os.Stat(filepath.Join(cacheDir, cachedir.CacheDirMarkerFile))
	require.NoError(t, err)

	for _, subdir := range []string{"contents", "metadata", "own-writes", "blob-list", "index-blobs"} {
		entries, readErr := os.ReadDir(filepath.Join(cacheDir, subdir))
		require.NoError(t, readErr, "expected %q subdirectory to be preserved", subdir)
		require.Empty(t, entries, "expected %q subdirectory to be empty", subdir)
	}

	// Active storages must still be able to write and read after full clear.
	contentID2 := blob.ID("dd44445555666677778888-content")
	metaID3 := blob.ID("ee55556666777788889999-meta")

	require.NoError(t, contentsSt.PutBlob(ctx, contentID2, gather.FromSlice([]byte("c-after-full")), blob.PutOptions{}))
	require.NoError(t, metadataSt.PutBlob(ctx, metaID3, gather.FromSlice([]byte("m-after-full")), blob.PutOptions{}))

	buf.Reset()
	require.NoError(t, contentsSt.GetBlob(ctx, contentID2, 0, -1, &buf))
	require.Equal(t, []byte("c-after-full"), buf.ToByteSlice())

	buf.Reset()
	require.NoError(t, metadataSt.GetBlob(ctx, metaID3, 0, -1, &buf))
	require.Equal(t, []byte("m-after-full"), buf.ToByteSlice())

	// Partial clear on a subdirectory that does not exist should succeed cleanly.
	require.NoError(t, os.RemoveAll(filepath.Join(cacheDir, "indexes")))
	env.RunAndExpectSuccess(t, "cache", "clear", "--partial=indexes")
}
