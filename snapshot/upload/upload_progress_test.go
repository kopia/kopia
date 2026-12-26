package upload

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCountingUploadProgressSnapshotUploadedBytes(t *testing.T) {
	var progress CountingUploadProgress
	progress.UploadStarted()
	progress.UploadedBytes(100)
	progress.UploadedBytes(200)

	require.EqualValues(t, 300, progress.Snapshot().TotalUploadedBytes)
}
