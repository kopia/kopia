package upload

import (
	"context"
	"io"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/fs"
	"github.com/kopia/kopia/internal/mockfs"
	"github.com/kopia/kopia/internal/testlogging"
	"github.com/kopia/kopia/internal/testutil"
	"github.com/kopia/kopia/repo"
	"github.com/kopia/kopia/repo/compression"
	"github.com/kopia/kopia/repo/object"
	"github.com/kopia/kopia/snapshot"
	"github.com/kopia/kopia/snapshot/policy"
	"github.com/kopia/kopia/snapshot/snapshotfs"
)

type countingOpenObjectRepo struct {
	repo.Repository

	mu         sync.Mutex
	openCounts map[object.ID]int
}

func newCountingOpenObjectRepo(rep repo.Repository) *countingOpenObjectRepo {
	return &countingOpenObjectRepo{
		Repository: rep,
		openCounts: map[object.ID]int{},
	}
}

func (r *countingOpenObjectRepo) OpenObject(ctx context.Context, id object.ID) (object.Reader, error) {
	r.mu.Lock()
	r.openCounts[id]++
	r.mu.Unlock()

	return r.Repository.OpenObject(ctx, id)
}

func (r *countingOpenObjectRepo) resetCounts() {
	r.mu.Lock()
	r.openCounts = map[object.ID]int{}
	r.mu.Unlock()
}

func (r *countingOpenObjectRepo) openCount(id object.ID) int {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.openCounts[id]
}

func mustReadEntryAtPath(t *testing.T, ctx context.Context, rep repo.Repository, man *snapshot.Manifest, pathElems ...string) fs.Entry {
	t.Helper()

	cur := snapshotfs.EntryFromDirEntry(rep, man.RootEntry)

	for _, name := range pathElems {
		dir := testutil.EnsureType[fs.Directory](t, cur)

		child, err := dir.Child(ctx, name)
		require.NoError(t, err, "missing child %q", name)

		cur = child
	}

	return cur
}

func mustReadFileContents(t *testing.T, ctx context.Context, rep repo.Repository, man *snapshot.Manifest, pathElems ...string) string {
	t.Helper()

	ent := mustReadEntryAtPath(t, ctx, rep, man, pathElems...)
	f := testutil.EnsureType[fs.File](t, ent)

	r, err := f.Open(ctx)
	require.NoError(t, err)

	defer r.Close() //nolint:errcheck

	b, err := io.ReadAll(r)
	require.NoError(t, err)

	return string(b)
}

func mustReadSymlinkTarget(t *testing.T, ctx context.Context, rep repo.Repository, man *snapshot.Manifest, pathElems ...string) string {
	t.Helper()

	ent := mustReadEntryAtPath(t, ctx, rep, man, pathElems...)
	sl := testutil.EnsureType[fs.Symlink](t, ent)

	target, err := sl.Readlink(ctx)
	require.NoError(t, err)

	return target
}

func TestUploadFromRepositorySameMetadataContentChangeAndCacheReuse(t *testing.T) {
	t.Parallel()

	ctx := testlogging.Context(t)

	srcTH := newUploadTestHarness(ctx, t)
	t.Cleanup(srcTH.cleanup)

	dstTH := newUploadTestHarness(ctx, t)
	t.Cleanup(dstTH.cleanup)

	policyTree := policy.BuildTree(nil, policy.DefaultPolicy)
	si := snapshot.SourceInfo{Host: "host", UserName: "user", Path: "/src"}

	// Create source snapshot 1.
	dir1 := mockfs.NewDirectory()
	dir1.AddFile("changed.txt", []byte("version 1"), 0o644)
	dir1.AddFile("unchanged.txt", []byte("stay same"), 0o644)
	dir1.AddFile("meta_changed.txt", []byte("same body"), 0o644)
	dir1.AddDir("sub", 0o755)
	dir1.AddFile("sub/nested.txt", []byte("nested v1"), 0o644)
	dir1.AddDir("dirA", 0o755)
	dir1.AddFile("dirA/same.txt", []byte("content A"), 0o644)
	dir1.AddDir("dirB", 0o755)
	dir1.AddFile("dirB/same.txt", []byte("content B"), 0o644)
	dir1.AddSymlink("link_changed", "target1", 0o777)
	dir1.AddSymlink("link_same", "target0", 0o777)

	srcUploader := NewUploader(srcTH.repo)
	srcSnap1, err := srcUploader.Upload(ctx, dir1, policyTree, si)
	require.NoError(t, err)

	// Migrate snapshot 1 to destination repository.
	countingSrcRepo := newCountingOpenObjectRepo(srcTH.repo)
	dstUploader := NewUploader(dstTH.repo)

	srcRoot1, err := snapshotfs.SnapshotRoot(countingSrcRepo, srcSnap1)
	require.NoError(t, err)

	dstSnap1, err := dstUploader.UploadFromRepository(ctx, countingSrcRepo, srcRoot1, policyTree, si)
	require.NoError(t, err)

	// Create source snapshot 2 where changed files and symlinks have IDENTICAL size,
	// mtime, mode, and owner as snapshot 1, while unchanged files keep the same source ObjectID.
	dir2 := mockfs.NewDirectory()
	dir2.AddFile("changed.txt", []byte("version 2"), 0o644)
	dir2.AddFile("unchanged.txt", []byte("stay same"), 0o644)
	dir2.AddFile("meta_changed.txt", []byte("same body"), 0o600)
	dir2.AddDir("sub", 0o755)
	dir2.AddFile("sub/nested.txt", []byte("nested v2"), 0o644)
	dir2.AddDir("dirA", 0o755)
	dir2.AddFile("dirA/same.txt", []byte("content A"), 0o644)
	dir2.AddDir("dirB", 0o755)
	dir2.AddFile("dirB/same.txt", []byte("content C"), 0o644)
	dir2.AddSymlink("link_changed", "target2", 0o777)
	dir2.AddSymlink("link_same", "target0", 0o777)

	// Upload without previous manifest so sourceRepo hashes the new contents cleanly.
	srcSnap2, err := srcUploader.Upload(ctx, dir2, policyTree, si)
	require.NoError(t, err)

	unchangedSrcOID := testutil.EnsureType[object.HasObjectID](t, mustReadEntryAtPath(t, ctx, srcTH.repo, srcSnap2, "unchanged.txt")).ObjectID()
	metaChangedSrcOID := testutil.EnsureType[object.HasObjectID](t, mustReadEntryAtPath(t, ctx, srcTH.repo, srcSnap2, "meta_changed.txt")).ObjectID()
	dirASrcOID := testutil.EnsureType[object.HasObjectID](t, mustReadEntryAtPath(t, ctx, srcTH.repo, srcSnap2, "dirA", "same.txt")).ObjectID()
	linkSameSrcOID := testutil.EnsureType[object.HasObjectID](t, mustReadEntryAtPath(t, ctx, srcTH.repo, srcSnap2, "link_same")).ObjectID()

	countingSrcRepo.resetCounts()

	srcRoot2, err := snapshotfs.SnapshotRoot(countingSrcRepo, srcSnap2)
	require.NoError(t, err)

	dstSnap2, err := dstUploader.UploadFromRepository(
		ctx,
		countingSrcRepo,
		srcRoot2,
		policyTree,
		si,
		PreviousSnapshotPair{Dest: dstSnap1, Source: srcSnap1},
	)
	require.NoError(t, err)

	// All changed files and symlinks MUST have their new contents in destination.
	require.Equal(t, "version 2", mustReadFileContents(t, ctx, dstTH.repo, dstSnap2, "changed.txt"))
	require.Equal(t, "nested v2", mustReadFileContents(t, ctx, dstTH.repo, dstSnap2, "sub", "nested.txt"))
	require.Equal(t, "content C", mustReadFileContents(t, ctx, dstTH.repo, dstSnap2, "dirB", "same.txt"))
	require.Equal(t, "target2", mustReadSymlinkTarget(t, ctx, dstTH.repo, dstSnap2, "link_changed"))

	// Unchanged files and symlinks keep their contents AND were never re-read from sourceRepo.
	require.Equal(t, "stay same", mustReadFileContents(t, ctx, dstTH.repo, dstSnap2, "unchanged.txt"))
	require.Equal(t, "content A", mustReadFileContents(t, ctx, dstTH.repo, dstSnap2, "dirA", "same.txt"))
	require.Equal(t, "target0", mustReadSymlinkTarget(t, ctx, dstTH.repo, dstSnap2, "link_same"))

	require.Zero(t, countingSrcRepo.openCount(unchangedSrcOID), "unchanged file should not be re-read from source repo")
	require.Zero(t, countingSrcRepo.openCount(metaChangedSrcOID), "file with unchanged source ObjectID should not be re-read from source repo")
	require.Zero(t, countingSrcRepo.openCount(dirASrcOID), "unchanged file in dirA should not be re-read from source repo")
	require.Zero(t, countingSrcRepo.openCount(linkSameSrcOID), "unchanged symlink should not be re-read from source repo")

	// Metadata-only change preserves updated permissions while reusing destination content.
	metaEntry := mustReadEntryAtPath(t, ctx, dstTH.repo, dstSnap2, "meta_changed.txt")
	require.Equal(t, os.FileMode(0o600), metaEntry.Mode())
	require.Equal(t, "same body", mustReadFileContents(t, ctx, dstTH.repo, dstSnap2, "meta_changed.txt"))

	// Verify cache hit/miss stats: 4 cached (unchanged.txt, meta_changed.txt, dirA/same.txt, link_same),
	// 3 non-cached files (changed.txt, sub/nested.txt, dirB/same.txt).
	require.Equal(t, int32(4), dstSnap2.Stats.CachedFiles)
	require.Equal(t, int32(3), dstSnap2.Stats.NonCachedFiles)
}

func TestUploadFromRepositoryUnpairedPreviousNeverReuses(t *testing.T) {
	t.Parallel()

	ctx := testlogging.Context(t)

	srcTH := newUploadTestHarness(ctx, t)
	t.Cleanup(srcTH.cleanup)

	dstTH := newUploadTestHarness(ctx, t)
	t.Cleanup(dstTH.cleanup)

	policyTree := policy.BuildTree(nil, policy.DefaultPolicy)
	si := snapshot.SourceInfo{Host: "host", UserName: "user", Path: "/src"}

	dir1 := mockfs.NewDirectory()
	dir1.AddFile("file.txt", []byte("version 1"), 0o644)

	dir2 := mockfs.NewDirectory()
	dir2.AddFile("file.txt", []byte("version 2"), 0o644)

	srcUploader := NewUploader(srcTH.repo)
	srcSnap1, err := srcUploader.Upload(ctx, dir1, policyTree, si)
	require.NoError(t, err)

	srcSnap2, err := srcUploader.Upload(ctx, dir2, policyTree, si)
	require.NoError(t, err)

	dstUploader := NewUploader(dstTH.repo)

	srcRoot1, err := snapshotfs.SnapshotRoot(srcTH.repo, srcSnap1)
	require.NoError(t, err)

	dstSnap1, err := dstUploader.UploadFromRepository(ctx, srcTH.repo, srcRoot1, policyTree, si)
	require.NoError(t, err)

	// Case 1: UploadFromRepository with a pair missing its Source manifest must not reuse dstSnap1.
	srcRoot2, err := snapshotfs.SnapshotRoot(srcTH.repo, srcSnap2)
	require.NoError(t, err)

	dstSnap2, err := dstUploader.UploadFromRepository(
		ctx,
		srcTH.repo,
		srcRoot2,
		policyTree,
		si,
		PreviousSnapshotPair{Dest: dstSnap1, Source: nil},
	)
	require.NoError(t, err)
	require.Equal(t, "version 2", mustReadFileContents(t, ctx, dstTH.repo, dstSnap2, "file.txt"))
	require.Zero(t, dstSnap2.Stats.CachedFiles)
	require.Equal(t, int32(1), dstSnap2.Stats.NonCachedFiles)

	// Case 2 (defense in depth): Direct Upload with snapshotfs entries and unpaired previous manifest
	// must NOT reuse stale destination content based solely on metadataEquals.
	srcRoot2Again, err := snapshotfs.SnapshotRoot(srcTH.repo, srcSnap2)
	require.NoError(t, err)

	dstSnap3, err := dstUploader.Upload(ctx, srcRoot2Again, policyTree, si, dstSnap1)
	require.NoError(t, err)
	require.Equal(t, "version 2", mustReadFileContents(t, ctx, dstTH.repo, dstSnap3, "file.txt"))
	require.Zero(t, dstSnap3.Stats.CachedFiles)
	require.Equal(t, int32(1), dstSnap3.Stats.NonCachedFiles)
}

func TestUploadFromRepositoryFileVsSymlinkSameContent(t *testing.T) {
	t.Parallel()

	ctx := testlogging.Context(t)

	srcTH := newUploadTestHarness(ctx, t)
	t.Cleanup(srcTH.cleanup)

	dstTH := newUploadTestHarness(ctx, t)
	t.Cleanup(dstTH.cleanup)

	policyTree := policy.BuildTree(nil, policy.DefaultPolicy)
	si := snapshot.SourceInfo{Host: "host", UserName: "user", Path: "/src"}

	// Snapshot 1 has a symlink pointing to "same-data".
	dir1 := mockfs.NewDirectory()
	dir1.AddSymlink("item", "same-data", 0o777)

	// Snapshot 2 replaces it with a regular file containing the exact same bytes ("same-data"),
	// which produces the same content hash / ObjectID in sourceRepo.
	dir2 := mockfs.NewDirectory()
	dir2.AddFile("item", []byte("same-data"), 0o644)

	srcUploader := NewUploader(srcTH.repo)
	srcSnap1, err := srcUploader.Upload(ctx, dir1, policyTree, si)
	require.NoError(t, err)

	srcSnap2, err := srcUploader.Upload(ctx, dir2, policyTree, si)
	require.NoError(t, err)

	dstUploader := NewUploader(dstTH.repo)

	srcRoot1, err := snapshotfs.SnapshotRoot(srcTH.repo, srcSnap1)
	require.NoError(t, err)

	dstSnap1, err := dstUploader.UploadFromRepository(ctx, srcTH.repo, srcRoot1, policyTree, si)
	require.NoError(t, err)

	srcRoot2, err := snapshotfs.SnapshotRoot(srcTH.repo, srcSnap2)
	require.NoError(t, err)

	dstSnap2, err := dstUploader.UploadFromRepository(
		ctx,
		srcTH.repo,
		srcRoot2,
		policyTree,
		si,
		PreviousSnapshotPair{Dest: dstSnap1, Source: srcSnap1},
	)
	require.NoError(t, err)

	// Regular file must NOT reuse symlink's cached object even when source bytes match.
	require.Zero(t, dstSnap2.Stats.CachedFiles)
	require.Equal(t, int32(1), dstSnap2.Stats.NonCachedFiles)
	require.Equal(t, "same-data", mustReadFileContents(t, ctx, dstTH.repo, dstSnap2, "item"))
}

func TestUploadFromRepositoryPerDirectoryCompressionPolicy(t *testing.T) {
	t.Parallel()

	ctx := testlogging.Context(t)

	srcTH := newUploadTestHarness(ctx, t)
	t.Cleanup(srcTH.cleanup)

	dstTH := newUploadTestHarness(ctx, t)
	t.Cleanup(dstTH.cleanup)

	srcPolicyTree := policy.BuildTree(nil, policy.DefaultPolicy)
	dstPolicyTree := policy.BuildTree(map[string]*policy.Policy{
		"./dirA": {
			CompressionPolicy: policy.CompressionPolicy{
				CompressorName: "pgzip",
			},
		},
		"./dirB": {
			CompressionPolicy: policy.CompressionPolicy{
				CompressorName: "none",
			},
		},
	}, policy.DefaultPolicy)

	si := snapshot.SourceInfo{Host: "host", UserName: "user", Path: "/src"}

	compressibleA1 := make([]byte, 4096)
	compressibleA2 := make([]byte, 4096)
	compressibleB1 := make([]byte, 4096)

	for i := range compressibleA1 {
		compressibleA1[i] = 'a'
		compressibleA2[i] = 'b'
		compressibleB1[i] = 'c'
	}

	dir1 := mockfs.NewDirectory()
	dir1.AddDir("dirA", 0o755)
	dir1.AddFile("dirA/data.txt", compressibleA1, 0o644)
	dir1.AddDir("dirB", 0o755)
	dir1.AddFile("dirB/data.txt", compressibleB1, 0o644)

	dir2 := mockfs.NewDirectory()
	dir2.AddDir("dirA", 0o755)
	dir2.AddFile("dirA/data.txt", compressibleA2, 0o644)
	dir2.AddDir("dirB", 0o755)
	dir2.AddFile("dirB/data.txt", compressibleB1, 0o644)

	srcUploader := NewUploader(srcTH.repo)
	srcSnap1, err := srcUploader.Upload(ctx, dir1, srcPolicyTree, si)
	require.NoError(t, err)

	srcSnap2, err := srcUploader.Upload(ctx, dir2, srcPolicyTree, si)
	require.NoError(t, err)

	dstUploader := NewUploader(dstTH.repo)

	srcRoot1, err := snapshotfs.SnapshotRoot(srcTH.repo, srcSnap1)
	require.NoError(t, err)

	dstSnap1, err := dstUploader.UploadFromRepository(ctx, srcTH.repo, srcRoot1, dstPolicyTree, si)
	require.NoError(t, err)

	srcRoot2, err := snapshotfs.SnapshotRoot(srcTH.repo, srcSnap2)
	require.NoError(t, err)

	dstSnap2, err := dstUploader.UploadFromRepository(
		ctx,
		srcTH.repo,
		srcRoot2,
		dstPolicyTree,
		si,
		PreviousSnapshotPair{Dest: dstSnap1, Source: srcSnap1},
	)
	require.NoError(t, err)

	require.Equal(t, string(compressibleA2), mustReadFileContents(t, ctx, dstTH.repo, dstSnap2, "dirA", "data.txt"))
	require.Equal(t, string(compressibleB1), mustReadFileContents(t, ctx, dstTH.repo, dstSnap2, "dirB", "data.txt"))
	require.Equal(t, int32(1), dstSnap2.Stats.CachedFiles)
	require.Equal(t, int32(1), dstSnap2.Stats.NonCachedFiles)

	// Verify dirA/data.txt in destination was stored using pgzip compression and
	// dirB/data.txt remained uncompressed under its per-directory policy.
	dirAEntry := mustReadEntryAtPath(t, ctx, dstTH.repo, dstSnap2, "dirA", "data.txt")
	cidA, _, ok := testutil.EnsureType[object.HasObjectID](t, dirAEntry).ObjectID().ContentID()
	require.True(t, ok)

	ciA, err := dstTH.repo.ContentInfo(ctx, cidA)
	require.NoError(t, err)
	require.Equal(t, compression.ByName["pgzip"].HeaderID(), ciA.CompressionHeaderID)
	require.Equal(t, mockfs.DefaultModTime, dirAEntry.ModTime().In(time.UTC))

	dirBEntry := mustReadEntryAtPath(t, ctx, dstTH.repo, dstSnap2, "dirB", "data.txt")
	cidB, _, ok := testutil.EnsureType[object.HasObjectID](t, dirBEntry).ObjectID().ContentID()
	require.True(t, ok)

	ciB, err := dstTH.repo.ContentInfo(ctx, cidB)
	require.NoError(t, err)
	require.Zero(t, ciB.CompressionHeaderID)
}
