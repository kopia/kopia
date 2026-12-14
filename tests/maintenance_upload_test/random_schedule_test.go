package maintenance_upload_test

// Randomized schedules of uploads, retention and full maintenance on one repository.
//
// Invariants checked after every step:
//   - full maintenance never fails
//   - every snapshot that was saved can be read back in full
//
// The disk flips between a few fixed versions, so an upload regularly needs data that
// belonged to an expired snapshot and is marked deleted.

import (
	"context"
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/repo"
	"github.com/kopia/kopia/snapshot"
)

const (
	randDiskSize = 6 << 20

	// number of schedules and the number of days in each one.
	randSeeds = 8
	randDays  = 16
)

type randRun struct {
	s       *scenario
	rnd     *rand.Rand
	version int
}

// runUpload uploads through the API server like the CLI (optionally handing over previous
// snapshots) and calls the hook between the upload and saving the snapshot.
func (r *randRun) runUpload(t *testing.T, cliLike, save bool, between func()) {
	t.Helper()

	u := r.s.openUpload(t, viaAPIServer)

	var previous []*snapshot.Manifest

	if cliLike {
		var err error

		previous, err = snapshot.FindPreviousManifests(u.ctx, u.w, r.s.sourceInfo(), nil)
		require.NoError(t, err)
	}

	r.s.uploadSource(t, u, previous...)

	if between != nil {
		between()
	}

	if save {
		r.s.saveSnapshot(t, u)
	} else {
		r.s.flushAndClose(t, u)
	}
}

// retain keeps the newest `keep` snapshots, like a retention policy.
func (r *randRun) retain(t *testing.T, keep int) {
	t.Helper()

	require.NoError(t, r.s.directSession(t, "retention", func(ctx context.Context, w repo.DirectRepositoryWriter) error {
		ids, err := snapshot.ListSnapshotManifests(ctx, w, nil, nil)
		if err != nil {
			return err
		}

		mans, err := snapshot.LoadSnapshots(ctx, w, ids)
		if err != nil {
			return err
		}

		mans = snapshot.SortByTime(mans, true) // newest first
		for i, m := range mans {
			if i >= keep {
				if err := w.DeleteManifest(ctx, m.ID); err != nil {
					return err
				}
			}
		}

		return w.Flush(ctx)
	}))
}

func TestRandomSchedules_UploadsRetentionAndMaintenance(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping randomized schedules in short mode")
	}

	for seed := range randSeeds {
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
			t.Parallel()

			r := &randRun{s: newScenario(t), rnd: rand.New(rand.NewPCG(uint64(seed), 42))}
			keep := 1 + r.rnd.IntN(2)

			for day := range randDays {
				require.NoError(t, r.runDay(t, keep), "seed %d, day %d", seed, day)
			}
		})
	}
}

// runDay simulates one day: the disk may change, an upload runs, snapshots beyond the
// retention are deleted, and full maintenance runs before, during or after the upload, or
// not at all. It returns an error if a saved snapshot cannot be read back.
func (r *randRun) runDay(t *testing.T, keep int) error {
	t.Helper()

	// new day, about 24h later
	r.s.ft.Advance(22*time.Hour + time.Duration(r.rnd.IntN(120))*time.Minute)

	// the disk changes to one of three versions, or stays as it is
	if v := r.rnd.IntN(4); v < 3 && v != r.version {
		r.version = v
		r.s.writeSource(t, randomBytes(byte(100+v), randDiskSize))
	}

	cliLike := r.rnd.IntN(2) == 0
	save := r.rnd.IntN(6) != 0 // one upload in six does not create a manifest
	phase := r.rnd.IntN(4)     // 0 before, 1 between upload and save, 2 after, 3 no maintenance today

	maint := func() {
		require.NoError(t, r.s.maintenance(t), "maintenance failed")
	}

	var between func()

	switch phase {
	case 0:
		maint()

		r.s.ft.Advance(time.Hour)
	case 1:
		between = func() {
			r.s.ft.Advance(3 * time.Minute)

			maint()

			r.s.ft.Advance(3 * time.Minute)
		}
	}

	r.runUpload(t, cliLike, save, between)

	r.retain(t, keep)

	if phase == 2 {
		r.s.ft.Advance(time.Hour)

		maint()
	}

	_, err := r.s.verifySnapshots(t)

	return errors.Wrap(err, "a saved snapshot cannot be read back")
}
