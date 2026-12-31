package restore

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/fs"
	"github.com/kopia/kopia/internal/mockfs"
)

func TestValidateEntryName(t *testing.T) {
	for _, name := range []string{"file.txt", "dir", "..hidden", "a b", "name.with.dots"} {
		require.NoError(t, validateEntryName(name), name)
	}

	for _, name := range []string{"", ".", "..", "sub/file", "../escaped", "a/../b", "/abs", string(os.PathSeparator) + "x"} {
		require.Error(t, validateEntryName(name), name)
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

// failFinishDirectoryOutput fails to finish the directory with the given path, if any.
type failFinishDirectoryOutput struct {
	Output

	path string
	err  error
}

func (o *failFinishDirectoryOutput) FinishDirectory(ctx context.Context, relativePath string, e fs.Directory) error {
	if o.path != "" && relativePath == o.path {
		return o.err
	}

	return o.Output.FinishDirectory(ctx, relativePath, e)
}

func TestEntryIgnoreErrorsRestoresParentDirectoryAttributes(t *testing.T) {
	errDamaged := errors.New("damaged")

	cases := map[string]struct {
		damage     func(dir *mockfs.Directory)
		failFinish string
	}{
		"unreadable file": {
			damage: func(dir *mockfs.Directory) {
				dir.AddFileWithSource("bad.txt", 0o644, func() (mockfs.ReaderSeekerCloser, error) {
					return nil, errDamaged
				})
			},
		},
		"unreadable directory": {
			damage: func(dir *mockfs.Directory) {
				dir.AddDir("bad", 0o755).FailReaddir(errDamaged)
			},
		},
		"directory attributes not set": {
			damage: func(dir *mockfs.Directory) {
				dir.AddDir("bad", 0o755)
			},
			failFinish: "sub/bad",
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			targetDir := filepath.Join(t.TempDir(), "target")

			root := mockfs.NewDirectory()
			sub := root.AddDir("sub", 0o755)
			sub.AddFile("good.txt", []byte("content"), 0o644)
			tc.damage(sub)

			out := &FilesystemOutput{
				TargetPath:           targetDir,
				OverwriteDirectories: true,
				OverwriteFiles:       true,
				SkipOwners:           true,
			}
			require.NoError(t, out.Init(ctx))

			st, err := Entry(ctx, nil, &failFinishDirectoryOutput{out, tc.failFinish, errDamaged}, root, Options{
				Parallel:               1,
				IgnoreErrors:           true,
				RestoreDirEntryAtDepth: math.MaxInt32,
			})
			require.NoError(t, err)
			require.EqualValues(t, 1, st.IgnoredErrorCount)
			require.FileExists(t, filepath.Join(targetDir, "sub", "good.txt"))

			for _, dir := range []string{targetDir, filepath.Join(targetDir, "sub")} {
				fi, err := os.Stat(dir)
				require.NoError(t, err)
				require.WithinDuration(t, mockfs.DefaultModTime, fi.ModTime(), 0, dir)
			}
		})
	}
}
