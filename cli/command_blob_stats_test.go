package cli_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/internal/testutil"
	"github.com/kopia/kopia/repo/blob"
	"github.com/kopia/kopia/tests/testenv"
)

func TestBlobStatsJSON(t *testing.T) {
	t.Parallel()

	e := testenv.NewCLITest(t, testenv.RepoFormatNotImportant, testenv.NewInProcRunner(t))

	e.RunAndExpectSuccess(t, "repo", "create", "filesystem", "--path", e.RepoDir, "--disable-repository-log")
	defer e.RunAndExpectSuccess(t, "repo", "disconnect")

	var blobs []blob.Metadata

	testutil.MustParseJSONLines(t, e.RunAndExpectSuccess(t, "blob", "list", "--prefix=q", "--json"), &blobs)
	require.NotEmpty(t, blobs)

	var total int64
	for _, b := range blobs {
		total += b.Length
	}

	var stats struct {
		Count        int   `json:"count"`
		TotalBytes   int64 `json:"totalBytes"`
		AverageBytes int64 `json:"averageBytes"`
		Histogram    []struct {
			MinBytes          int64  `json:"minBytes"`
			MaxBytesExclusive *int64 `json:"maxBytesExclusive"`
			Count             int    `json:"count"`
			TotalBytes        int64  `json:"totalBytes"`
		} `json:"histogram"`
	}

	testutil.MustParseJSONLines(t, e.RunAndExpectSuccess(t, "blob", "stats", "--prefix=q", "--json", "--json-indent"), &stats)
	require.Equal(t, len(blobs), stats.Count)
	require.Equal(t, total, stats.TotalBytes)
	require.Equal(t, total/int64(len(blobs)), stats.AverageBytes)
	require.Len(t, stats.Histogram, 9)
	require.Zero(t, stats.Histogram[0].MinBytes)
	require.Nil(t, stats.Histogram[8].MaxBytesExclusive)

	var (
		count int
		size  int64
	)

	for i, bucket := range stats.Histogram {
		if i > 0 {
			require.Equal(t, &bucket.MinBytes, stats.Histogram[i-1].MaxBytesExclusive)
		}

		count += bucket.Count
		size += bucket.TotalBytes
	}

	require.Equal(t, stats.Count, count)
	require.Equal(t, stats.TotalBytes, size)

	raw := e.RunAndExpectSuccess(t, "blob", "stats", "--prefix=q", "--raw")
	require.GreaterOrEqual(t, len(raw), 3)
	require.Equal(t, fmt.Sprintf("Count: %d", len(blobs)), raw[0])
	require.Equal(t, fmt.Sprintf("Total: %d", total), raw[1])
	require.Equal(t, fmt.Sprintf("Average: %d", stats.AverageBytes), raw[2])

	testutil.MustParseJSONLines(t, e.RunAndExpectSuccess(t, "blob", "stats", "--prefix=missing", "--json", "--raw"), &stats)
	require.Zero(t, stats.Count)
	require.Zero(t, stats.TotalBytes)
	require.Zero(t, stats.AverageBytes)
}
