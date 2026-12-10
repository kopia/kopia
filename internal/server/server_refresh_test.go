package server

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/internal/auth"
	"github.com/kopia/kopia/internal/clock"
	"github.com/kopia/kopia/internal/passwordpersist"
	"github.com/kopia/kopia/internal/repotesting"
	"github.com/kopia/kopia/internal/testlogging"
	"github.com/kopia/kopia/repo"
	"github.com/kopia/kopia/repo/blob"
	"github.com/kopia/kopia/repo/maintenance"
	"github.com/kopia/kopia/repo/manifest"
	"github.com/kopia/kopia/snapshot"
	"github.com/kopia/kopia/snapshot/policy"
)

const maintenanceScheduleBlobID = "kopia.maintenance"

// stallPoint blocks a storage operation, once armed, until it is released.
type stallPoint struct {
	armed   atomic.Bool
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func newStallPoint() *stallPoint {
	return &stallPoint{entered: make(chan struct{}), release: make(chan struct{})}
}

func (p *stallPoint) maybeStall(ctx context.Context) {
	if !p.armed.Load() {
		return
	}

	p.once.Do(func() { close(p.entered) })

	select {
	case <-p.release:
	case <-ctx.Done():
	}
}

// stallingRepo is a direct repository whose Refresh and maintenance schedule reads can be stalled,
// like a repository on a storage backend that stops responding.
type stallingRepo struct {
	repo.DirectRepository

	refresh  *stallPoint
	schedule *stallPoint
	// global stalls lookups of the global policy, which a refresh does after it has listed the sources
	// and the policies.
	global *stallPoint
}

func (r *stallingRepo) FindManifests(ctx context.Context, labels map[string]string) ([]*manifest.EntryMetadata, error) {
	if r.global != nil && labels[policy.PolicyTypeLabel] == policy.PolicyTypeGlobal {
		r.global.maybeStall(ctx)
	}

	return r.DirectRepository.FindManifests(ctx, labels) //nolint:wrapcheck
}

func (r *stallingRepo) Refresh(ctx context.Context) error {
	r.refresh.maybeStall(ctx)

	return r.DirectRepository.Refresh(ctx) //nolint:wrapcheck
}

func (r *stallingRepo) BlobReader() blob.Reader {
	return &stallingBlobReader{Reader: r.DirectRepository.BlobReader(), schedule: r.schedule}
}

type stallingBlobReader struct {
	blob.Reader

	schedule *stallPoint
}

func (r *stallingBlobReader) GetBlob(ctx context.Context, id blob.ID, offset, length int64, output blob.OutputBuffer) error {
	if id == maintenanceScheduleBlobID {
		r.schedule.maybeStall(ctx)
	}

	return r.Reader.GetBlob(ctx, id, offset, length, output) //nolint:wrapcheck
}

func TestServer_Refresh_StalledStorageDoesNotBlockServer(t *testing.T) {
	cases := []struct {
		name  string
		stall func(r *stallingRepo) *stallPoint
	}{
		{"RepositoryRefresh", func(r *stallingRepo) *stallPoint { return r.refresh }},
		{"MaintenanceScheduleRead", func(r *stallingRepo) *stallPoint { return r.schedule }},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, env := repotesting.NewEnvironment(t, repotesting.FormatNotImportant)

			// Make this client the maintenance owner, so that the maintenance refresh reads the schedule blob.
			// Both cycles are disabled, so maintenance never runs and only Refresh reads the schedule.
			require.NoError(t, repo.DirectWriteSession(ctx, env.RepositoryWriter, repo.WriteSessionOptions{}, func(ctx context.Context, dw repo.DirectRepositoryWriter) error {
				p := maintenance.DefaultParams()
				p.Owner = env.Repository.ClientOptions().UsernameAtHost()
				p.QuickCycle.Enabled = false
				p.FullCycle.Enabled = false

				return maintenance.SetParams(ctx, dw, &p)
			}))

			dr, ok := env.Repository.(repo.DirectRepository)
			require.True(t, ok)
			require.NoError(t, dr.Refresh(ctx))

			s, err := New(ctx, &Options{
				ConfigFile:      env.ConfigFile(),
				PasswordPersist: passwordpersist.File(),
				Authorizer:      auth.LegacyAuthorizer(),
				RefreshInterval: time.Hour,
			})
			require.NoError(t, err)

			rep := &stallingRepo{DirectRepository: dr, refresh: newStallPoint(), schedule: newStallPoint()}
			require.NoError(t, s.SetRepository(ctx, rep))

			t.Cleanup(func() { s.SetRepository(testlogging.ContextForCleanup(t), nil) })

			sp := tc.stall(rep)
			sp.armed.Store(true)

			refreshDone := make(chan struct{})

			go func() {
				defer close(refreshDone)

				s.Refresh()
			}()

			select {
			case <-sp.entered:
			case <-time.After(10 * time.Second):
				t.Fatal("refresh did not reach the stalled storage call")
			}

			defer func() {
				close(sp.release)
				<-refreshDone
			}()

			// Every API request starts with captureRequestContext, which reads the repository.
			requireReturnsWithin(t, "Repository() (request context)", func() { s.Repository() })
			requireReturnsWithin(t, "getSchedulerItems", func() { s.getSchedulerItems(ctx, clock.Now()) })
		})
	}
}

func requireReturnsWithin(t *testing.T, what string, f func()) {
	t.Helper()

	done := make(chan struct{})

	go func() {
		defer close(done)

		f()
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("%v blocked while a refresh was stalled in storage I/O", what)
	}
}

// newServerWithStallingRepo returns a server for a new repository that has a policy for each of the given
// sources, so that the server starts a source manager for them.
func newServerWithStallingRepo(t *testing.T, sources ...snapshot.SourceInfo) (context.Context, *Server, *stallingRepo) {
	t.Helper()

	ctx, env := repotesting.NewEnvironment(t, repotesting.FormatNotImportant)

	require.NoError(t, repo.WriteSession(ctx, env.RepositoryWriter, repo.WriteSessionOptions{}, func(ctx context.Context, w repo.RepositoryWriter) error {
		for _, src := range sources {
			if err := policy.SetPolicy(ctx, w, src, &policy.Policy{}); err != nil {
				return err //nolint:wrapcheck
			}
		}

		return nil
	}))

	dr, ok := env.Repository.(repo.DirectRepository)
	require.True(t, ok)
	require.NoError(t, dr.Refresh(ctx))

	s, err := New(ctx, &Options{
		ConfigFile:      env.ConfigFile(),
		PasswordPersist: passwordpersist.File(),
		Authorizer:      auth.LegacyAuthorizer(),
		RefreshInterval: time.Hour,
	})
	require.NoError(t, err)

	rep := &stallingRepo{DirectRepository: dr, refresh: newStallPoint(), schedule: newStallPoint(), global: newStallPoint()}
	require.NoError(t, s.SetRepository(ctx, rep))

	t.Cleanup(func() { s.SetRepository(testlogging.ContextForCleanup(t), nil) })

	return ctx, s, rep
}

// refreshStalledAfterListingSources starts a refresh and returns once it has listed the sources and the
// policies and stalls. Calling the returned function lets the refresh finish and waits for it.
func refreshStalledAfterListingSources(t *testing.T, s *Server, rep *stallingRepo) (finish func()) {
	t.Helper()

	rep.global.armed.Store(true)

	refreshDone := make(chan struct{})

	go func() {
		defer close(refreshDone)

		s.Refresh()
	}()

	select {
	case <-rep.global.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("refresh did not reach the stalled storage call")
	}

	// Only the refresh stalls. The requests made while it is stalled read storage as usual.
	rep.global.armed.Store(false)

	return func() {
		close(rep.global.release)
		<-refreshDone
	}
}

func sourceManagerOf(s *Server, src snapshot.SourceInfo) *sourceManager {
	s.serverMutex.RLock()
	defer s.serverMutex.RUnlock()

	return s.sourceManagers[src]
}

// A source created while a refresh reads the sources is not in what the refresh read. The refresh must not
// stop its manager.
func TestServer_Refresh_KeepsSourceCreatedDuringRefresh(t *testing.T) {
	ctx, s, rep := newServerWithStallingRepo(t)
	finish := refreshStalledAfterListingSources(t, s, rep)

	// As handleSourcesCreate does: write the policy, then create the source manager.
	src := snapshot.SourceInfo{UserName: rep.ClientOptions().Username, Host: rep.ClientOptions().Hostname, Path: t.TempDir()}
	require.NoError(t, repo.WriteSession(ctx, rep, repo.WriteSessionOptions{}, func(ctx context.Context, w repo.RepositoryWriter) error {
		return policy.SetPolicy(ctx, w, src, &policy.Policy{})
	}))

	sm := s.getOrCreateSourceManager(ctx, src)
	require.NotNil(t, sm)

	finish()

	require.Same(t, sm, sourceManagerOf(s, src), "the refresh replaced or removed the source created during it")
}

// A source deleted while a refresh reads the sources is still in what the refresh read. The refresh must not
// start a manager for it again.
func TestServer_Refresh_DoesNotRecreateSourceDeletedDuringRefresh(t *testing.T) {
	src := snapshot.SourceInfo{UserName: "user", Host: "host", Path: "/deleted"}
	ctx, s, rep := newServerWithStallingRepo(t, src)
	require.NotNil(t, sourceManagerOf(s, src))

	finish := refreshStalledAfterListingSources(t, s, rep)

	// As handleDeleteSnapshots does with DeleteSourceAndPolicy: delete the source manager, then the policy.
	require.True(t, s.deleteSourceManager(ctx, src))
	require.NoError(t, repo.WriteSession(ctx, rep, repo.WriteSessionOptions{}, func(ctx context.Context, w repo.RepositoryWriter) error {
		return policy.RemovePolicy(ctx, w, src)
	}))

	finish()

	require.Nil(t, sourceManagerOf(s, src), "the refresh recreated the source deleted during it")
}
