package upload

import (
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCountingUploadProgressSnapshotUploadedBytes(t *testing.T) {
	var progress CountingUploadProgress
	progress.UploadStarted()
	progress.UploadedBytes(100)
	progress.UploadedBytes(200)

	snapshot := progress.Snapshot()
	require.Equal(t, int64(300), atomic.LoadInt64(&snapshot.TotalUploadedBytes))
}
