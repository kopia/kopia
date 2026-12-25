package restore

import (
	"archive/tar"
	"archive/zip"
	"compress/gzip"
	"context"
	"io"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/internal/mockfs"
)

func TestRestoreSingleFileRootToZipArchive(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := mockfs.NewFile("top.txt", []byte("top"), 0o644)

	archivePath := filepath.Join(t.TempDir(), "out.zip")
	f, err := os.Create(archivePath)
	require.NoError(t, err)

	out := NewZipOutput(f, zip.Deflate)

	_, err = Entry(ctx, nil, out, root, Options{Parallel: 1, RestoreDirEntryAtDepth: math.MaxInt32})
	require.NoError(t, err)

	names := zipEntryNames(t, archivePath)
	require.Equal(t, []string{"top.txt"}, names)
}

func TestRestoreSingleFileRootToTarArchive(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := mockfs.NewFile("top.txt", []byte("top"), 0o644)

	archivePath := filepath.Join(t.TempDir(), "out.tar")
	f, err := os.Create(archivePath)
	require.NoError(t, err)

	out := NewTarOutput(f)

	_, err = Entry(ctx, nil, out, root, Options{Parallel: 1, RestoreDirEntryAtDepth: math.MaxInt32})
	require.NoError(t, err)

	names := tarEntryNames(t, archivePath, false)
	require.Equal(t, []string{"top.txt"}, names)
}

func TestRestoreSingleFileRootToTgzArchive(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := mockfs.NewFile("top.txt", []byte("top"), 0o644)

	archivePath := filepath.Join(t.TempDir(), "out.tgz")
	f, err := os.Create(archivePath)
	require.NoError(t, err)

	out := NewTarOutput(gzip.NewWriter(f))

	_, err = Entry(ctx, nil, out, root, Options{Parallel: 1, RestoreDirEntryAtDepth: math.MaxInt32})
	require.NoError(t, err)

	names := tarEntryNames(t, archivePath, true)
	require.Equal(t, []string{"top.txt"}, names)
}

func zipEntryNames(t *testing.T, archivePath string) []string {
	t.Helper()

	zr, err := zip.OpenReader(archivePath)
	require.NoError(t, err)

	defer zr.Close()

	var names []string

	for _, f := range zr.File {
		names = append(names, f.Name)
	}

	return names
}

func tarEntryNames(t *testing.T, archivePath string, gzipped bool) []string {
	t.Helper()

	f, err := os.Open(archivePath)
	require.NoError(t, err)

	defer f.Close()

	var tr *tar.Reader

	if gzipped {
		gz, err := gzip.NewReader(f)
		require.NoError(t, err)

		defer gz.Close()

		tr = tar.NewReader(gz)
	} else {
		tr = tar.NewReader(f)
	}

	var names []string

	for {
		h, err := tr.Next()
		if err == io.EOF {
			break
		}

		require.NoError(t, err)
		names = append(names, h.Name)
	}

	return names
}
