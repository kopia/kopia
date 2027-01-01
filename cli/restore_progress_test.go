package cli

import (
	"bytes"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/internal/timetrack"
	"github.com/kopia/kopia/snapshot/restore"
)

func TestRestoreProgressSkipsExistingFiles(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		var stderr bytes.Buffer

		progress := &cliRestoreProgress{
			enableProgress: true,
			out:            textOutput{svc: &App{stderrWriter: &stderr}},
			eta:            timetrack.Start(),
		}
		stats := restore.Stats{
			EnqueuedFileCount:     3,
			EnqueuedTotalFileSize: 1000,
			SkippedCount:          1,
			SkippedTotalFileSize:  600,
			RestoredFileCount:     1,
			RestoredTotalFileSize: 200,
		}

		// Only 400 bytes need copying. Skipping the first file should not inflate the transfer rate.
		time.Sleep(2 * time.Second)
		progress.SetCounters(stats)
		require.Contains(t, stderr.String(), "100 B/s (50.0%) remaining 2s")

		stderr.Reset()
		time.Sleep(2 * time.Second)

		stats.RestoredFileCount++
		stats.RestoredTotalFileSize += 200
		progress.SetCounters(stats)
		require.Contains(t, stderr.String(), "100 B/s (100.0%) remaining 0s")
	})
}
