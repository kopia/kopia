package restore_test

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/fs"
	"github.com/kopia/kopia/internal/mockfs"
	"github.com/kopia/kopia/internal/repotesting"
	"github.com/kopia/kopia/repo"
	"github.com/kopia/kopia/repo/object"
	"github.com/kopia/kopia/snapshot/restore"
	"github.com/kopia/kopia/snapshot/snapshotfs"
	"github.com/kopia/kopia/snapshot/upload"
)

// Restoring an entry by its object ID alone must not make the target read-only or date it from 1970.
func TestRestoreByObjectIDKeepsTargetAttributes(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX permissions")
	}

	ctx, te := repotesting.NewEnvironment(t, repotesting.FormatNotImportant)

	src := mockfs.NewDirectory()
	src.AddDir("sub", 0o700).AddFile("file.txt", []byte("content"), 0o640)

	var rootOID object.ID

	require.NoError(t, repo.WriteSession(ctx, te.Repository, repo.WriteSessionOptions{}, func(ctx context.Context, w repo.RepositoryWriter) error {
		man, err := upload.NewUploader(w).Upload(ctx, src, nil, te.LocalPathSourceInfo("/dummy/path"))
		require.NoError(t, err)

		rootOID = man.RootObjectID()

		return nil
	}))

	byPath := func(p string) fs.Entry {
		e, err := snapshotfs.FilesystemEntryFromIDWithPath(ctx, te.Repository, rootOID.String()+"/"+p, false)
		require.NoError(t, err)

		return e
	}

	byObjectID := func(p string) fs.Entry {
		oid := byPath(p).(object.HasObjectID).ObjectID() //nolint:forcetypeassert

		e, err := snapshotfs.FilesystemEntryFromIDWithPath(ctx, te.Repository, oid.String(), false)
		require.NoError(t, err)

		return e
	}

	t.Run("directory by object ID", func(t *testing.T) {
		target, createdAt := restoreIntoDir(ctx, t, te.Repository, byObjectID("sub"))

		requireAttributes(t, target, 0o750, createdAt)

		data, err := os.ReadFile(filepath.Join(target, "file.txt"))
		require.NoError(t, err)
		require.Equal(t, "content", string(data))
	})

	t.Run("directory by path", func(t *testing.T) {
		target, _ := restoreIntoDir(ctx, t, te.Repository, byPath("sub"))

		requireOriginalAttributes(t, target, 0o700)
	})

	t.Run("file by object ID", func(t *testing.T) {
		target, createdAt := restoreIntoFile(ctx, t, te.Repository, byObjectID("sub/file.txt"))

		// 0600 is the mode the restore creates files with.
		requireAttributes(t, target, 0o600, createdAt)

		data, err := os.ReadFile(target)
		require.NoError(t, err)
		require.Equal(t, "content", string(data))
	})

	t.Run("file by path", func(t *testing.T) {
		target, _ := restoreIntoFile(ctx, t, te.Repository, byPath("sub/file.txt"))

		requireOriginalAttributes(t, target, 0o640)
	})
}

func requireAttributes(t *testing.T, path string, mode os.FileMode, notBefore time.Time) {
	t.Helper()

	st, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, mode, st.Mode().Perm())
	require.False(t, st.ModTime().Before(notBefore), "%v dated %v", path, st.ModTime())
}

func requireOriginalAttributes(t *testing.T, path string, mode os.FileMode) {
	t.Helper()

	st, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, mode, st.Mode().Perm())
	require.True(t, st.ModTime().Equal(mockfs.DefaultModTime), "%v dated %v", path, st.ModTime())
}

// restoreIntoDir restores e into an existing 0750 directory and returns it with its creation time.
func restoreIntoDir(ctx context.Context, t *testing.T, rep repo.Repository, e fs.Entry) (string, time.Time) {
	t.Helper()

	target := filepath.Join(t.TempDir(), "target")
	require.NoError(t, os.Mkdir(target, 0o750))

	before, err := os.Stat(target)
	require.NoError(t, err)

	restoreTo(ctx, t, rep, e, target)

	return target, before.ModTime()
}

// restoreIntoFile restores e as a new file and returns its path with the time just before the restore.
func restoreIntoFile(ctx context.Context, t *testing.T, rep repo.Repository, e fs.Entry) (string, time.Time) {
	t.Helper()

	dir := t.TempDir()

	before, err := os.Stat(dir)
	require.NoError(t, err)

	target := filepath.Join(dir, "restored.txt")
	restoreTo(ctx, t, rep, e, target)

	return target, before.ModTime()
}

func restoreTo(ctx context.Context, t *testing.T, rep repo.Repository, e fs.Entry, target string) {
	t.Helper()

	out := &restore.FilesystemOutput{
		TargetPath:           target,
		OverwriteDirectories: true,
		OverwriteFiles:       true,
		SkipOwners:           true,
	}
	require.NoError(t, out.Init(ctx))

	_, err := restore.Entry(ctx, rep, out, e, restore.Options{Parallel: 1, RestoreDirEntryAtDepth: math.MaxInt32})
	require.NoError(t, err)
}
