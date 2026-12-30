package format_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/internal/blobtesting"
	"github.com/kopia/kopia/internal/faketime"
	"github.com/kopia/kopia/internal/testlogging"
	"github.com/kopia/kopia/repo/blob"
	"github.com/kopia/kopia/repo/format"
)

const (
	oldPassword = "old-password"
	newPassword = "new-password"
)

var errPutFailed = errors.New("put failed")

// putFault describes how PutBlob behaves for one blob ID: the first `skip` calls succeed,
// the next `fail` calls return errPutFailed, optionally after the data has been stored.
type putFault struct {
	skip, fail int
	stored     bool
}

// putFaultStorage injects PutBlob failures per blob ID, including failures that are reported
// after the blob has been written, as can happen when a connection drops after the upload.
type putFaultStorage struct {
	blob.Storage

	mu sync.Mutex
	// +checklocks:mu
	faults map[blob.ID]*putFault

	onFail func()
}

func (s *putFaultStorage) PutBlob(ctx context.Context, id blob.ID, data blob.Bytes, opts blob.PutOptions) error {
	s.mu.Lock()
	f := s.faults[id]
	shouldFail, stored := false, false

	switch {
	case f == nil:
	case f.skip > 0:
		f.skip--
	case f.fail > 0:
		f.fail--
		shouldFail, stored = true, f.stored
	}
	s.mu.Unlock()

	if !shouldFail {
		return s.Storage.PutBlob(ctx, id, data, opts)
	}

	if stored {
		if err := s.Storage.PutBlob(ctx, id, data, opts); err != nil {
			return err
		}
	}

	if s.onFail != nil {
		s.onFail()
	}

	return errPutFailed
}

// newPasswordChangeTestManager initializes a repository with oldPassword in st and returns a
// format manager that writes through the fault-injecting storage.
func newPasswordChangeTestManager(t *testing.T, st blob.Storage, faults map[blob.ID]*putFault) (*format.Manager, *putFaultStorage) {
	t.Helper()

	ctx := testlogging.Context(t)

	cf2 := cf
	cf2.Version = format.FormatVersion3
	cf2.EnablePasswordChange = true

	repoConfig := &format.RepositoryConfig{
		ContentFormat: cf2,
		UpgradeLock:   uli,
	}

	require.NoError(t, format.Initialize(ctx, st, &format.KopiaRepositoryJSON{}, repoConfig, format.BlobStorageConfiguration{}, oldPassword))

	fst := &putFaultStorage{Storage: st, faults: faults}
	nowFunc := faketime.NewTimeAdvance(time.Date(2020, 1, 1, 12, 0, 0, 0, time.UTC)).NowFunc()

	mgr, err := format.NewManagerWithCache(ctx, fst, cacheDuration, oldPassword, nowFunc, format.NewMemoryBlobCache(nowFunc))
	require.NoError(t, err)

	return mgr, fst
}

// requireOpensOnlyWith verifies that a new connection to st succeeds with the given password
// and fails with the other one.
func requireOpensOnlyWith(t *testing.T, st blob.Storage, password string) {
	t.Helper()

	ctx := testlogging.Context(t)
	nowFunc := faketime.NewTimeAdvance(time.Date(2020, 1, 1, 12, 0, 0, 0, time.UTC)).NowFunc()

	for _, p := range []string{oldPassword, newPassword} {
		_, err := format.NewManagerWithCache(ctx, st, cacheDuration, p, nowFunc, format.NewMemoryBlobCache(nowFunc))

		if p == password {
			require.NoError(t, err, "repository does not open with %q", p)
		} else {
			require.Error(t, err, "repository opens with %q", p)
		}
	}
}

// Regression tests for https://github.com/kopia/kopia/issues/3049: a failed write must never
// leave `kopia.repository` and `kopia.blobcfg` encrypted with different passwords.
func TestChangePasswordFailedWrite(t *testing.T) {
	cases := []struct {
		name         string
		faults       map[blob.ID]*putFault
		wantErr      bool
		wantPassword string
	}{
		{
			name:         "format blob not written",
			faults:       map[blob.ID]*putFault{format.KopiaRepositoryBlobID: {fail: 1}},
			wantErr:      true,
			wantPassword: oldPassword,
		},
		{
			name:         "format blob written despite the error",
			faults:       map[blob.ID]*putFault{format.KopiaRepositoryBlobID: {fail: 1, stored: true}},
			wantPassword: newPassword,
		},
		{
			name:         "blobcfg blob not written",
			faults:       map[blob.ID]*putFault{format.KopiaBlobCfgBlobID: {fail: 1}},
			wantErr:      true,
			wantPassword: oldPassword,
		},
		{
			name:         "blobcfg blob written despite the error",
			faults:       map[blob.ID]*putFault{format.KopiaBlobCfgBlobID: {fail: 1, stored: true}},
			wantErr:      true,
			wantPassword: oldPassword,
		},
		{
			name: "rollback succeeds after retries",
			faults: map[blob.ID]*putFault{
				format.KopiaRepositoryBlobID: {fail: 1},
				format.KopiaBlobCfgBlobID:    {skip: 1, fail: 2},
			},
			wantErr:      true,
			wantPassword: oldPassword,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ctx := testlogging.Context(t)
			st := blobtesting.NewMapStorage(blobtesting.DataMap{}, nil, nil)
			mgr, _ := newPasswordChangeTestManager(t, st, tc.faults)

			err := mgr.ChangePassword(ctx, newPassword)
			if tc.wantErr {
				require.ErrorIs(t, err, errPutFailed)
			} else {
				require.NoError(t, err)
			}

			requireOpensOnlyWith(t, st, tc.wantPassword)
			mustGetMutableParameters(t, mgr)
		})
	}
}

func TestChangePasswordFailedWriteKeepsManagerUsable(t *testing.T) {
	t.Parallel()

	ctx := testlogging.Context(t)
	st := blobtesting.NewMapStorage(blobtesting.DataMap{}, nil, nil)
	mgr, _ := newPasswordChangeTestManager(t, st, map[blob.ID]*putFault{format.KopiaRepositoryBlobID: {fail: 1}})

	require.ErrorIs(t, mgr.ChangePassword(ctx, newPassword), errPutFailed)
	require.True(t, mgr.SupportsPasswordChange())

	// the manager still uses the old password, so retrying the change works.
	require.NoError(t, mgr.ChangePassword(ctx, newPassword))
	requireOpensOnlyWith(t, st, newPassword)
}

func TestChangePasswordRollsBackAfterCancellation(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(testlogging.Context(t))
	defer cancel()

	st := blobtesting.NewMapStorage(blobtesting.DataMap{}, nil, nil)
	mgr, fst := newPasswordChangeTestManager(t, st, map[blob.ID]*putFault{format.KopiaRepositoryBlobID: {fail: 1}})

	// the format blob write fails because the user interrupted the command.
	fst.onFail = cancel

	require.ErrorIs(t, mgr.ChangePassword(ctx, newPassword), errPutFailed)
	requireOpensOnlyWith(t, st, oldPassword)
}

func TestChangePasswordReportsFailedRollback(t *testing.T) {
	t.Parallel()

	ctx := testlogging.Context(t)
	st := blobtesting.NewMapStorage(blobtesting.DataMap{}, nil, nil)
	mgr, _ := newPasswordChangeTestManager(t, st, map[blob.ID]*putFault{
		format.KopiaRepositoryBlobID: {fail: 1},
		format.KopiaBlobCfgBlobID:    {skip: 1, fail: 100},
	})

	err := mgr.ChangePassword(ctx, newPassword)
	require.ErrorIs(t, err, errPutFailed)
	require.ErrorContains(t, err, "could not be rolled back")
}
