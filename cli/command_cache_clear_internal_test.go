package cli

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/internal/cache"
	"github.com/kopia/kopia/internal/cachedir"
	"github.com/kopia/kopia/internal/dirutil"
	"github.com/kopia/kopia/internal/gather"
	"github.com/kopia/kopia/internal/testlogging"
	"github.com/kopia/kopia/internal/testutil"
	"github.com/kopia/kopia/repo/blob"
	"github.com/kopia/kopia/repo/blob/filesystem"
)

func TestClearCacheDirectoryActiveStorageContinuesWorking(t *testing.T) {
	ctx := testlogging.Context(t)
	cacheDir := testutil.TempDirectory(t)

	metadataSt, err := cache.NewStorageOrNil(ctx, cacheDir, 10<<20, "metadata")
	require.NoError(t, err)

	contentsSt, err := cache.NewStorageOrNil(ctx, cacheDir, 10<<20, "contents")
	require.NoError(t, err)

	// Use blob IDs longer than sharded's UnshardedLength (20) to exercise 2-char shard directories.
	metaBeforeID := blob.ID("faf60a6fcdsa12ddas342c1133a985d-meta-before")
	contentBeforeID := blob.ID("3b4123xd4d172b9613ads1231d437-content-before")

	require.NoError(t, metadataSt.PutBlob(ctx, metaBeforeID, gather.FromSlice([]byte("meta-before")), blob.PutOptions{}))
	require.NoError(t, contentsSt.PutBlob(ctx, contentBeforeID, gather.FromSlice([]byte("content-before")), blob.PutOptions{}))

	require.NoError(t, clearCacheDirectory(ctx, cacheDir))

	// Previously cached blobs must be gone.
	var buf gather.WriteBuffer
	defer buf.Close()

	require.ErrorIs(t, metadataSt.GetBlob(ctx, metaBeforeID, 0, -1, &buf), blob.ErrBlobNotFound)
	require.ErrorIs(t, contentsSt.GetBlob(ctx, contentBeforeID, 0, -1, &buf), blob.ErrBlobNotFound)

	// Active storage handles must still be able to write and read without ErrTopLevelDirectoryNotFound.
	metaAfterID := blob.ID("faf60a6fcdsa12ddas342c1133a985d-meta-after")
	contentAfterID := blob.ID("3b4123xd4d172b9613ads1231d437-content-after")

	require.NoError(t, metadataSt.PutBlob(ctx, metaAfterID, gather.FromSlice([]byte("meta-after")), blob.PutOptions{}))
	require.NoError(t, contentsSt.PutBlob(ctx, contentAfterID, gather.FromSlice([]byte("content-after")), blob.PutOptions{}))

	buf.Reset()
	require.NoError(t, metadataSt.GetBlob(ctx, metaAfterID, 0, -1, &buf))
	require.Equal(t, []byte("meta-after"), buf.ToByteSlice())

	buf.Reset()
	require.NoError(t, contentsSt.GetBlob(ctx, contentAfterID, 0, -1, &buf))
	require.Equal(t, []byte("content-after"), buf.ToByteSlice())
}

func TestClearCacheDirectoryPreservesSubdirs(t *testing.T) {
	ctx := testlogging.Context(t)
	cacheDir := testutil.TempDirectory(t)

	require.NoError(t, cachedir.WriteCacheMarker(cacheDir))

	rootFormatFile := filepath.Join(cacheDir, "kopia.repository")
	require.NoError(t, os.WriteFile(rootFormatFile, []byte("cached-format"), 0o600))

	shardedSubdirs := []string{"contents", "metadata", "index-blobs", "server-contents"}
	shardedStorages := make(map[string]cache.Storage, len(shardedSubdirs))

	for _, subdir := range shardedSubdirs {
		st, err := cache.NewStorageOrNil(ctx, cacheDir, 10<<20, subdir)
		require.NoError(t, err)
		require.NotNil(t, st)

		shardedStorages[subdir] = st

		id := blob.ID("abcdef0123456789abcdef-" + subdir)
		require.NoError(t, st.PutBlob(ctx, id, gather.FromSlice([]byte("before-clear-"+subdir)), blob.PutOptions{}))
	}

	flatSubdirs := []string{"own-writes", "blob-list"}
	flatStorages := make(map[string]blob.Storage, len(flatSubdirs))

	for _, subdir := range flatSubdirs {
		dir := filepath.Join(cacheDir, subdir)
		require.NoError(t, os.MkdirAll(dir, cache.DirMode))

		st, err := filesystem.New(ctx, &filesystem.Options{
			Path:            dir,
			DirectoryShards: []int{},
		}, false)
		require.NoError(t, err)

		flatStorages[subdir] = st

		require.NoError(t, st.PutBlob(ctx, blob.ID("marker-"+subdir), gather.FromSlice([]byte("marker-data")), blob.PutOptions{}))
	}

	indexesDir := filepath.Join(cacheDir, "indexes")
	require.NoError(t, os.MkdirAll(indexesDir, cache.DirMode))
	require.NoError(t, os.WriteFile(filepath.Join(indexesDir, "n1234.sndx"), []byte("index-data"), 0o600))

	require.NoError(t, clearCacheDirectory(ctx, cacheDir))

	// Root marker must be preserved while root cached format blobs are removed.
	_, err := os.Stat(filepath.Join(cacheDir, cachedir.CacheDirMarkerFile))
	require.NoError(t, err)

	_, err = os.Stat(rootFormatFile)
	require.True(t, os.IsNotExist(err), "expected cached root format file to be removed, got err=%v", err)

	// Every top-level cache subdirectory must remain present and empty.
	allSubdirs := append(append([]string{}, shardedSubdirs...), flatSubdirs...)
	allSubdirs = append(allSubdirs, "indexes")

	for _, subdir := range allSubdirs {
		subPath := filepath.Join(cacheDir, subdir)

		entries, readErr := os.ReadDir(subPath)
		require.NoError(t, readErr, "cache subdirectory %q should still exist after clear", subdir)
		require.Empty(t, entries, "cache subdirectory %q should be empty after clear", subdir)
	}

	// Active sharded cache.Storage instances must continue to work.
	var buf gather.WriteBuffer
	defer buf.Close()

	for _, subdir := range shardedSubdirs {
		st := shardedStorages[subdir]

		buf.Reset()

		oldID := blob.ID("abcdef0123456789abcdef-" + subdir)
		require.ErrorIs(t, st.GetBlob(ctx, oldID, 0, -1, &buf), blob.ErrBlobNotFound)

		newID := blob.ID("fedcba9876543210fedcba-" + subdir)
		want := []byte("after-clear-" + subdir)
		require.NoError(t, st.PutBlob(ctx, newID, gather.FromSlice(want), blob.PutOptions{}))

		buf.Reset()
		require.NoError(t, st.GetBlob(ctx, newID, 0, -1, &buf))
		require.Equal(t, want, buf.ToByteSlice())
	}

	// Active flat filesystem.Storage instances (own-writes, blob-list) must continue to list and write.
	for _, subdir := range flatSubdirs {
		st := flatStorages[subdir]

		var count int

		require.NoError(t, st.ListBlobs(ctx, "", func(_ blob.Metadata) error {
			count++
			return nil
		}))
		require.Zero(t, count)

		newID := blob.ID("after-clear-" + subdir)
		want := []byte("new-marker-" + subdir)
		require.NoError(t, st.PutBlob(ctx, newID, gather.FromSlice(want), blob.PutOptions{}))

		buf.Reset()
		require.NoError(t, st.GetBlob(ctx, newID, 0, -1, &buf))
		require.Equal(t, want, buf.ToByteSlice())
	}
}

func TestClearCacheDirectoryNonExistent(t *testing.T) {
	ctx := testlogging.Context(t)
	nonExistent := filepath.Join(testutil.TempDirectory(t), "does-not-exist")

	require.NoError(t, clearCacheDirectory(ctx, nonExistent))
	require.NoError(t, clearCacheSubdirectory(ctx, nonExistent))

	_, err := os.Stat(nonExistent)
	require.True(t, os.IsNotExist(err), "clearing a non-existent directory should not create it")
}

func TestClearCacheSubdirectoryPreservesDir(t *testing.T) {
	ctx := testlogging.Context(t)
	cacheDir := testutil.TempDirectory(t)

	metadataSt, err := cache.NewStorageOrNil(ctx, cacheDir, 10<<20, "metadata")
	require.NoError(t, err)

	contentsSt, err := cache.NewStorageOrNil(ctx, cacheDir, 10<<20, "contents")
	require.NoError(t, err)

	metaID := blob.ID("faf60a6fcdsa12ddas342c1133a985d-meta")
	contentID := blob.ID("3b4123xd4d172b9613ads1231d437-content")

	require.NoError(t, metadataSt.PutBlob(ctx, metaID, gather.FromSlice([]byte("meta-val")), blob.PutOptions{}))
	require.NoError(t, contentsSt.PutBlob(ctx, contentID, gather.FromSlice([]byte("content-val")), blob.PutOptions{}))

	require.NoError(t, clearCacheSubdirectory(ctx, filepath.Join(cacheDir, "metadata")))

	// metadata directory must exist and be empty; contents must remain untouched.
	entries, err := os.ReadDir(filepath.Join(cacheDir, "metadata"))
	require.NoError(t, err)
	require.Empty(t, entries)

	var buf gather.WriteBuffer
	defer buf.Close()

	require.ErrorIs(t, metadataSt.GetBlob(ctx, metaID, 0, -1, &buf), blob.ErrBlobNotFound)

	buf.Reset()
	require.NoError(t, contentsSt.GetBlob(ctx, contentID, 0, -1, &buf))
	require.Equal(t, []byte("content-val"), buf.ToByteSlice())

	// Concurrent partial clears during active writes must never trigger ErrTopLevelDirectoryNotFound.
	var (
		stop        atomic.Bool
		wg          sync.WaitGroup
		topLevelErr atomic.Value
	)

	wg.Go(func() {
		payload := bytes.Repeat([]byte("m"), 64)

		for i := 0; !stop.Load(); i++ {
			id := blob.ID(fmt.Sprintf("%02x0123456789abcdef-meta-%d", i%16, i))
			if putErr := metadataSt.PutBlob(ctx, id, gather.FromSlice(payload), blob.PutOptions{}); putErr != nil {
				if topLevelErr.Load() == nil && errors.Is(putErr, dirutil.ErrTopLevelDirectoryNotFound) {
					topLevelErr.Store(putErr)
				}
			}
		}
	})

	for range 5 {
		require.NoError(t, clearCacheSubdirectory(ctx, filepath.Join(cacheDir, "metadata")))
	}

	stop.Store(true)
	wg.Wait()

	require.Nil(t, topLevelErr.Load(), "concurrent partial clears must never cause ErrTopLevelDirectoryNotFound")

	buf.Reset()

	newMetaID := blob.ID("faf60a6fcdsa12ddas342c1133a985d-meta-after")
	require.NoError(t, metadataSt.PutBlob(ctx, newMetaID, gather.FromSlice([]byte("ok")), blob.PutOptions{}))
	require.NoError(t, metadataSt.GetBlob(ctx, newMetaID, 0, -1, &buf))
	require.Equal(t, []byte("ok"), buf.ToByteSlice())
}

func TestClearCacheDirectoryConcurrentWrites(t *testing.T) {
	ctx := testlogging.Context(t)
	cacheDir := testutil.TempDirectory(t)

	contentsSt, err := cache.NewStorageOrNil(ctx, cacheDir, 10<<20, "contents")
	require.NoError(t, err)

	ownWritesDir := filepath.Join(cacheDir, "own-writes")
	require.NoError(t, os.MkdirAll(ownWritesDir, cache.DirMode))

	ownWritesSt, err := filesystem.New(ctx, &filesystem.Options{
		Path:            ownWritesDir,
		DirectoryShards: []int{},
	}, false)
	require.NoError(t, err)

	var (
		stop        atomic.Bool
		wg          sync.WaitGroup
		topLevelErr atomic.Value
	)

	wg.Go(func() {
		payload := bytes.Repeat([]byte("x"), 64)

		for i := 0; !stop.Load(); i++ {
			id := blob.ID(fmt.Sprintf("%02x0123456789abcdef-blob-%d", i%16, i))
			if putErr := contentsSt.PutBlob(ctx, id, gather.FromSlice(payload), blob.PutOptions{}); putErr != nil {
				if topLevelErr.Load() == nil && errors.Is(putErr, dirutil.ErrTopLevelDirectoryNotFound) {
					topLevelErr.Store(putErr)
				}
			}

			if putErr := ownWritesSt.PutBlob(ctx, id, gather.FromSlice(payload), blob.PutOptions{}); putErr != nil {
				if topLevelErr.Load() == nil && errors.Is(putErr, dirutil.ErrTopLevelDirectoryNotFound) {
					topLevelErr.Store(putErr)
				}
			}
		}
	})

	for range 5 {
		require.NoError(t, clearCacheDirectory(ctx, cacheDir))
	}

	stop.Store(true)
	wg.Wait()

	require.Nil(t, topLevelErr.Load(), "concurrent writes must never observe ErrTopLevelDirectoryNotFound")

	// Final write and read must succeed on both storages.
	var buf gather.WriteBuffer
	defer buf.Close()

	require.NoError(t, contentsSt.PutBlob(ctx, "aabbcc0123456789abcdef-final", gather.FromSlice([]byte("ok")), blob.PutOptions{}))
	require.NoError(t, contentsSt.GetBlob(ctx, "aabbcc0123456789abcdef-final", 0, -1, &buf))
	require.Equal(t, []byte("ok"), buf.ToByteSlice())

	buf.Reset()
	require.NoError(t, ownWritesSt.PutBlob(ctx, "ow-final", gather.FromSlice([]byte("ok")), blob.PutOptions{}))
	require.NoError(t, ownWritesSt.GetBlob(ctx, "ow-final", 0, -1, &buf))
	require.Equal(t, []byte("ok"), buf.ToByteSlice())
}
