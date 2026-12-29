package cli

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBlobStatsBucketBoundaries(t *testing.T) {
	t.Parallel()

	stats := newBlobStats()
	for _, size := range []int64{0, 9, 10, 99, 100, 99_999_999, 100_000_000, 100_000_001} {
		stats.add(size)
	}

	require.Equal(t, int64(8), stats.Count)
	require.Equal(t, []blobSizeBucket{
		{MinBytes: 0, MaxBytesExclusive: 10, Count: 2, TotalBytes: 9},
		{MinBytes: 10, MaxBytesExclusive: 100, Count: 2, TotalBytes: 109},
		{MinBytes: 100, MaxBytesExclusive: 1_000, Count: 1, TotalBytes: 100},
		{MinBytes: 1_000, MaxBytesExclusive: 10_000},
		{MinBytes: 10_000, MaxBytesExclusive: 100_000},
		{MinBytes: 100_000, MaxBytesExclusive: 1_000_000},
		{MinBytes: 1_000_000, MaxBytesExclusive: 10_000_000},
		{MinBytes: 10_000_000, MaxBytesExclusive: 100_000_000, Count: 1, TotalBytes: 99_999_999},
		{MinBytes: 100_000_000, Count: 2, TotalBytes: 200_000_001},
	}, stats.Histogram)
}
