package maintenance_upload_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A source is uploaded while full maintenance runs. Its data is already in the repository
// and marked deleted. Maintenance must not drop data that the snapshot references.
func TestUpload_OverlapsMaintenance(t *testing.T) {
	for _, c := range []connection{viaAPIServer, direct} {
		t.Run(string(c), func(t *testing.T) {
			s := newScenario(t)

			// An upload sends its data and saves no snapshot.
			s.flushAndClose(t, s.startUpload(t, c))

			// Daily full maintenance. The data from the upload is marked deleted.
			// Two maintenance runs are required to make it so that the next maintenance
			// run will mark the content from above as hard deleted in the index
			// unless it's rewritten.
			s.ft.Advance(24*time.Hour + time.Minute)
			require.NoError(t, s.maintenance(t))

			s.ft.Advance(24*time.Hour + time.Minute)
			require.NoError(t, s.maintenance(t))

			// The same source is uploaded again, and full maintenance runs after the data
			// was uploaded but before the snapshot is saved.
			s.ft.Advance(24 * time.Hour)
			u := s.startUpload(t, c)

			s.ft.Advance(time.Minute)
			require.NoError(t, s.maintenance(t))

			s.ft.Advance(time.Minute)
			s.saveSnapshot(t, u)

			// Snapshot GC must find everything the saved snapshot references, and the
			// snapshot must read back in full.
			s.ft.Advance(24 * time.Hour)
			require.NoError(t, s.maintenance(t), "the saved snapshot references content that maintenance dropped")

			files, err := s.verifySnapshots(t)
			require.NoError(t, err)
			require.Positive(t, files)
		})
	}
}

// A source is uploaded after full maintenance marked its data deleted. Nothing overlaps:
// maintenance has finished before the upload starts.
//
// The data must not be marked deleted once the snapshot is saved, and it must stay that way
// after maintenance has advanced the deletion watermark past the time of the first deletion.
func TestUpload_AfterMaintenanceMarkedDataDeleted(t *testing.T) {
	for _, c := range []connection{viaAPIServer, direct} {
		t.Run(string(c), func(t *testing.T) {
			s := newScenario(t)

			// An upload sends its data and saves no snapshot.
			s.flushAndClose(t, s.startUpload(t, c))

			uploaded := s.dataContents(t)
			require.Positive(t, uploaded.live, "the upload must have stored data contents")
			require.Zero(t, uploaded.deleted)

			// Full maintenance, once the data is old enough for snapshot GC, marks all of it deleted.
			s.ft.Advance(25 * time.Hour)
			require.NoError(t, s.maintenance(t))

			marked := s.dataContents(t)
			require.Equal(t, uploaded.live, marked.deleted, "all data contents must be marked deleted by snapshot GC")

			// The same source is uploaded again and the snapshot is saved.
			s.ft.Advance(time.Hour)
			s.saveSnapshot(t, s.startUpload(t, c))

			// Nothing the snapshot references may be marked deleted.
			require.Zero(t, s.dataContents(t).deleted, "data referenced by the saved snapshot is still marked deleted")

			// Two more full maintenance runs move the deletion watermark past the first deletion.
			for range 2 {
				s.ft.Advance(24*time.Hour + time.Minute)
				require.NoError(t, s.maintenance(t))
			}

			// The data is still not marked deleted, and the snapshot reads back in full.
			require.Zero(t, s.dataContents(t).deleted, "data referenced by the saved snapshot is marked deleted after maintenance")

			files, err := s.verifySnapshots(t)
			require.NoError(t, err)
			require.Positive(t, files)
		})
	}
}
