package restore

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/internal/mockfs"
	"github.com/kopia/kopia/internal/parallelwork"
)

func TestValidateEntryName(t *testing.T) {
	for _, name := range []string{"file.txt", "dir", "..hidden", "a b", "name.with.dots"} {
		require.NoError(t, validateEntryName(name), name)
	}

	for _, name := range []string{"", ".", "..", "sub/file", "../escaped", "a/../b", "/abs", string(os.PathSeparator) + "x"} {
		require.Error(t, validateEntryName(name), name)
	}

	require.NoError(t, validateEntryName("\xff"))
}

func TestRestoreNonUTF8NamesOnWindows(t *testing.T) {
	ctx := t.Context()
	root := mockfs.NewDirectory()
	root.AddFile("\xff", []byte("invalid"), 0o644)
	root.AddFile("good", []byte("valid"), 0o644)

	out := &FilesystemOutput{
		TargetPath:           t.TempDir(),
		OverwriteDirectories: true,
		OverwriteFiles:       true,
		SkipOwners:           true,
		SkipPermissions:      true,
		SkipTimes:            true,
	}
	require.NoError(t, out.Init(ctx))

	// A file restored by an older reader may have the replacement name.
	existing := filepath.Join(out.TargetPath, "\ufffd")
	require.NoError(t, os.WriteFile(existing, []byte("existing"), 0o600))

	c := copier{output: out, q: parallelwork.NewQueue(), windows: true, deleteExtra: true}
	done := false
	finish := func() error {
		done = true
		return nil
	}

	require.ErrorContains(t, c.copyDirectory(ctx, root, "", 0, math.MaxInt32, finish), "invalid UTF-8")
	require.FileExists(t, existing)

	c.ignoreErrors = true
	require.NoError(t, c.copyDirectory(ctx, root, "", 0, math.MaxInt32, finish))
	require.NoError(t, c.q.Process(ctx, 1))
	require.True(t, done)
	require.EqualValues(t, 1, c.stats.IgnoredErrorCount.Load())
	require.EqualValues(t, 1, c.stats.RestoredFileCount.Load())

	for name, want := range map[string]string{"good": "valid", "\ufffd": "existing"} {
		data, err := os.ReadFile(filepath.Join(out.TargetPath, name))
		require.NoError(t, err)
		require.Equal(t, want, string(data))
	}
}

func TestNonUTF8NamesInArchives(t *testing.T) {
	for _, out := range []Output{&ZipOutput{}, &TarOutput{}} {
		c := copier{output: out, windows: true}
		require.False(t, c.unsupportedName("\xff"))
	}
}

func TestEntryRejectsNamesEscapingTargetDirectory(t *testing.T) {
	for _, name := range []string{"..", "."} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			baseDir := t.TempDir()
			targetDir := filepath.Join(baseDir, "target")

			root := mockfs.NewDirectory()
			root.AddDir(name, 0o755).AddFile("escaped.txt", []byte("escaped"), 0o644)

			out := &FilesystemOutput{
				TargetPath:           targetDir,
				OverwriteDirectories: true,
				OverwriteFiles:       true,
				SkipOwners:           true,
				SkipPermissions:      true,
				SkipTimes:            true,
			}
			require.NoError(t, out.Init(ctx))

			_, err := Entry(ctx, nil, out, root, Options{Parallel: 1, RestoreDirEntryAtDepth: math.MaxInt32})
			require.ErrorContains(t, err, "invalid entry name")

			// nothing may be written outside of (or into) the restore target.
			require.NoFileExists(t, filepath.Join(baseDir, "escaped.txt"))
			require.NoFileExists(t, filepath.Join(targetDir, "escaped.txt"))
		})
	}
}

func TestEntryRestoresRegularNames(t *testing.T) {
	ctx := context.Background()
	targetDir := filepath.Join(t.TempDir(), "target")

	root := mockfs.NewDirectory()
	root.AddDir("sub", 0o755).AddFile("file.txt", []byte("content"), 0o644)

	out := &FilesystemOutput{
		TargetPath:           targetDir,
		OverwriteDirectories: true,
		OverwriteFiles:       true,
		SkipOwners:           true,
		SkipPermissions:      true,
		SkipTimes:            true,
	}
	require.NoError(t, out.Init(ctx))

	_, err := Entry(ctx, nil, out, root, Options{Parallel: 1, RestoreDirEntryAtDepth: math.MaxInt32})
	require.NoError(t, err)

	data, err := os.ReadFile(filepath.Join(targetDir, "sub", "file.txt"))
	require.NoError(t, err)
	require.Equal(t, "content", string(data))
}
