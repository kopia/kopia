// Package maintenance_upload_test checks that a snapshot never references content that
// full maintenance drops, when its data is already in the repository and marked deleted.
//
// Uploads go through the API server or through a direct repository connection. Maintenance
// runs on its own direct connection with the default safety parameters. All of them use one
// fake clock.
package maintenance_upload_test

import (
	"context"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/fs"
	"github.com/kopia/kopia/fs/localfs"
	"github.com/kopia/kopia/internal/faketime"
	"github.com/kopia/kopia/internal/gather"
	"github.com/kopia/kopia/internal/repotesting"
	"github.com/kopia/kopia/internal/servertesting"
	"github.com/kopia/kopia/internal/testlogging"
	"github.com/kopia/kopia/internal/testutil"
	"github.com/kopia/kopia/repo"
	"github.com/kopia/kopia/repo/compression"
	"github.com/kopia/kopia/repo/content"
	"github.com/kopia/kopia/repo/maintenance"
	"github.com/kopia/kopia/repo/object"
	"github.com/kopia/kopia/snapshot"
	"github.com/kopia/kopia/snapshot/policy"
	"github.com/kopia/kopia/snapshot/snapshotfs"
	"github.com/kopia/kopia/snapshot/snapshotmaintenance"
	"github.com/kopia/kopia/snapshot/upload"
)

const (
	sourceFileName = "disk.img"
	sourceFileSize = 24 << 20

	// No connection in these tests has this identity, so nothing runs maintenance on its
	// own schedule. In particular the API server does not: it only does for the owner.
	maintenanceOwner = "maintenance-owner@maintenance-host"
)

// connection is the way a test reaches the repository.
type connection string

const (
	viaAPIServer connection = "API_Server"
	direct       connection = "Direct"
)

// scenario is a repository, an API server in front of it, a source directory with one
// file, and a fake clock shared by all of them.
type scenario struct {
	ft        *faketime.TimeAdvance
	env       *repotesting.Environment
	server    *repo.APIServerInfo
	sourceDir string

	// number of repository connections opened by openRepository and not closed yet.
	openRepositories atomic.Int32
}

func testContext(tb testing.TB) context.Context {
	tb.Helper()

	return testlogging.ContextWithLevel(tb, testlogging.LevelError)
}

func randomBytes(seed byte, size int) []byte {
	data := make([]byte, size)
	_, _ = rand.NewChaCha8([32]byte{seed}).Read(data)

	return data
}

// newScenario starts on Tuesday 20:00 UTC.
func newScenario(t *testing.T) *scenario {
	t.Helper()

	ft := faketime.NewTimeAdvance(time.Date(2026, 11, 3, 20, 0, 0, 0, time.UTC))

	_, env := repotesting.NewEnvironment(t, repotesting.FormatNotImportant, repotesting.Options{
		OpenOptions: func(o *repo.Options) { o.TimeNowFunc = ft.NowFunc() },
	})

	s := &scenario{ft: ft, env: env, sourceDir: testutil.TempDirectory(t)}

	t.Cleanup(func() {
		if !t.Failed() {
			require.Zero(t, s.openRepositories.Load(), "repository connections left open")
		}
	})

	// The environment's own write session is not used. Its repository connection is the
	// one the API server serves, and the environment closes it when the test ends.
	require.NoError(t, env.RepositoryWriter.Close(testContext(t)))

	require.NoError(t, s.directSession(t, "set maintenance owner", func(ctx context.Context, w repo.DirectRepositoryWriter) error {
		params, err := maintenance.GetParams(ctx, w)
		if err != nil {
			return err
		}

		params.Owner = maintenanceOwner

		return maintenance.SetParams(ctx, w, params)
	}))

	require.NotEqual(t, maintenanceOwner, env.Repository.ClientOptions().UsernameAtHost(),
		"the API server must not be the maintenance owner")

	s.server = servertesting.StartServer(t, env, true)

	s.writeSource(t, randomBytes(7, sourceFileSize))

	return s
}

// writeSource replaces the content of the file in the source directory.
func (s *scenario) writeSource(tb testing.TB, data []byte) {
	tb.Helper()

	require.NoError(tb, os.WriteFile(filepath.Join(s.sourceDir, sourceFileName), data, 0o600))
}

func (s *scenario) sourceInfo() snapshot.SourceInfo {
	return snapshot.SourceInfo{Host: servertesting.TestHostname, UserName: servertesting.TestUsername, Path: s.sourceDir}
}

// openRepository opens a new repository connection. Test cleanup checks
// if all connections have been closed.
func (s *scenario) openRepository(t *testing.T, c connection) repo.Repository {
	t.Helper()

	var rep repo.Repository

	switch c {
	case viaAPIServer:
		var err error

		rep, err = servertesting.ConnectAndOpenAPIServer(t, testContext(t), s.server,
			repo.ClientOptions{Username: servertesting.TestUsername, Hostname: servertesting.TestHostname},
			content.CachingOptions{CacheDirectory: testutil.TempDirectory(t)},
			servertesting.TestPassword, &repo.Options{TimeNowFunc: s.ft.NowFunc()})
		require.NoError(t, err)
	case direct:
		rep = s.env.MustConnectOpenAnother(t, func(o *repo.Options) { o.TimeNowFunc = s.ft.NowFunc() })
	default:
		require.FailNow(t, "unknown connection", c)
	}

	s.openRepositories.Add(1)

	return rep
}

func (s *scenario) closeRepository(ctx context.Context, tb testing.TB, rep repo.Repository) {
	tb.Helper()

	require.NoError(tb, rep.Close(ctx))
	s.openRepositories.Add(-1)
}

// directSession runs fn in a write session on a new direct connection and closes it.
func (s *scenario) directSession(t *testing.T, purpose string, fn func(ctx context.Context, w repo.DirectRepositoryWriter) error) error {
	t.Helper()

	rep := s.openRepository(t, direct)
	defer s.closeRepository(testContext(t), t, rep)

	return repo.DirectWriteSession(testContext(t), testutil.EnsureType[repo.DirectRepository](t, rep),
		repo.WriteSessionOptions{Purpose: purpose}, fn)
}

// maintenance runs full maintenance (snapshot GC and the rest) with the default safety
// parameters. It is forced because the connection is not the maintenance owner.
func (s *scenario) maintenance(t *testing.T) error {
	t.Helper()

	return s.directSession(t, "maintenance", func(ctx context.Context, w repo.DirectRepositoryWriter) error {
		return snapshotmaintenance.Run(ctx, w, maintenance.ModeFull, true, maintenance.SafetyFull)
	})
}

// pendingUpload is an upload on its own connection that has not saved its snapshot yet.
type pendingUpload struct {
	rep repo.Repository
	ctx context.Context //nolint:containedctx
	w   repo.RepositoryWriter
	man *snapshot.Manifest

	closeOnce sync.Once
}

// openUpload opens the connection and the write session of an upload. They are closed by
// flushAndClose, or when the test ends if it fails before that.
func (s *scenario) openUpload(t *testing.T, c connection) *pendingUpload {
	t.Helper()

	rep := s.openRepository(t, c)

	ctx, w, err := rep.NewWriter(testContext(t), repo.WriteSessionOptions{Purpose: "upload"})
	if err != nil {
		s.closeRepository(testContext(t), t, rep)
	}

	require.NoError(t, err)

	u := &pendingUpload{rep: rep, ctx: ctx, w: w}

	// An open session of an API server client keeps the test server from shutting down.
	t.Cleanup(func() { s.closeUpload(testlogging.ContextForCleanup(t), t, u) })

	return u
}

// closeUpload closes the write session and the connection of the upload. Only the first
// call has an effect.
func (s *scenario) closeUpload(ctx context.Context, tb testing.TB, u *pendingUpload) {
	tb.Helper()

	u.closeOnce.Do(func() {
		defer s.closeRepository(ctx, tb, u.rep)

		require.NoError(tb, u.w.Close(ctx))
	})
}

// uploadSource uploads the source directory. The snapshot is not saved.
func (s *scenario) uploadSource(tb testing.TB, u *pendingUpload, previous ...*snapshot.Manifest) {
	tb.Helper()

	entry, err := localfs.Directory(s.sourceDir)
	require.NoError(tb, err)

	pt, err := policy.TreeForSource(u.ctx, u.w, s.sourceInfo())
	require.NoError(tb, err)

	u.man, err = upload.NewUploader(u.w).Upload(u.ctx, entry, pt, s.sourceInfo(), previous...)
	require.NoError(tb, err)
}

// startUpload uploads the source directory on a new connection and stops before the
// snapshot is saved.
func (s *scenario) startUpload(t *testing.T, c connection) *pendingUpload {
	t.Helper()

	u := s.openUpload(t, c)
	s.uploadSource(t, u)

	return u
}

// saveSnapshot saves the snapshot of the upload and closes its connection.
func (s *scenario) saveSnapshot(tb testing.TB, u *pendingUpload) {
	tb.Helper()

	_, err := snapshot.SaveSnapshot(u.ctx, u.w, u.man)
	require.NoError(tb, err)

	s.flushAndClose(tb, u)
}

// flushAndClose commits the uploaded data and closes the connection of the upload.
// Called right after startUpload it leaves what a failed upload leaves behind: data in the
// repository that no snapshot references.
func (s *scenario) flushAndClose(tb testing.TB, u *pendingUpload) {
	tb.Helper()

	require.NoError(tb, u.w.Flush(u.ctx))
	s.closeUpload(u.ctx, tb, u)
}

// writeDeletedContent writes a content directly to the repository and then deletes it. Returns the content ID of the written content.
func (s *scenario) writeDeletedContent(t *testing.T, data []byte, prefix content.IDPrefix) content.ID {
	t.Helper()

	var id content.ID

	require.NoError(t, s.directSession(t, "write content", func(ctx context.Context, w repo.DirectRepositoryWriter) error {
		var err error

		id, err = w.ContentManager().WriteContent(ctx, gather.FromSlice(data), prefix, compression.HeaderID(0))

		return err
	}))

	require.NoError(t, s.directSession(t, "delete content", func(ctx context.Context, w repo.DirectRepositoryWriter) error {
		return w.ContentManager().DeleteContent(ctx, id)
	}))

	return id
}

// contentReadWriter is what both the API server client and the content manager of a direct
// connection provide for reading and writing contents.
type contentReadWriter interface {
	GetContent(ctx context.Context, contentID content.ID) ([]byte, error)
	WriteContent(ctx context.Context, data gather.Bytes, prefix content.IDPrefix, comp compression.HeaderID) (content.ID, error)
}

// readThenWriteContent reads the content and then writes the same bytes, in one write
// session on a new connection. It returns the ID of the written content.
func (s *scenario) readThenWriteContent(t *testing.T, c connection, id content.ID, data []byte, prefix content.IDPrefix) content.ID {
	t.Helper()

	rep := s.openRepository(t, c)
	defer s.closeRepository(testContext(t), t, rep)

	ctx, w, err := rep.NewWriter(testContext(t), repo.WriteSessionOptions{Purpose: "write content again"})
	require.NoError(t, err)

	defer func() { require.NoError(t, w.Close(ctx)) }()

	var rw contentReadWriter

	if dw, ok := w.(repo.DirectRepositoryWriter); ok {
		rw = dw.ContentManager()
	} else {
		rw = testutil.EnsureType[contentReadWriter](t, w)
	}

	_, err = rw.GetContent(ctx, id)
	require.NoError(t, err)

	written, err := rw.WriteContent(ctx, gather.FromSlice(data), prefix, compression.HeaderID(0))
	require.NoError(t, err)

	require.NoError(t, w.Flush(ctx))

	return written
}

// isMarkedDeleted returns whether the content is marked deleted, as seen on a new direct connection.
func (s *scenario) isMarkedDeleted(t *testing.T, id content.ID) bool {
	t.Helper()

	var deleted bool

	require.NoError(t, s.directSession(t, "content info", func(ctx context.Context, w repo.DirectRepositoryWriter) error {
		ci, err := w.ContentReader().ContentInfo(ctx, id)
		deleted = ci.Deleted

		return err
	}))

	return deleted
}

// dataContents is the state of the data (non-prefixed) contents in the repository.
type dataContents struct {
	live, deleted int
}

// dataContents returns the state of the data contents as seen on a new direct connection.
func (s *scenario) dataContents(t *testing.T) dataContents {
	t.Helper()

	var st dataContents

	require.NoError(t, s.directSession(t, "list contents", func(ctx context.Context, w repo.DirectRepositoryWriter) error {
		return w.ContentReader().IterateContents(ctx, content.IterateOptions{IncludeDeleted: true}, func(ci content.Info) error {
			if ci.ContentID.HasPrefix() {
				return nil
			}

			if !ci.Deleted {
				st.live++
				return nil
			}

			st.deleted++

			return nil
		})
	}))

	return st
}

// verifySnapshots reads back every file of every snapshot in the repository. It returns
// the number of files it read and the first error.
func (s *scenario) verifySnapshots(t *testing.T) (int, error) {
	t.Helper()

	var files atomic.Int32

	err := s.directSession(t, "verify snapshots", func(ctx context.Context, w repo.DirectRepositoryWriter) error {
		ids, err := snapshot.ListSnapshotManifests(ctx, w, nil, nil)
		if err != nil {
			return err
		}

		manifests, err := snapshot.LoadSnapshots(ctx, w, ids)
		if err != nil {
			return err
		}

		verifier := snapshotfs.NewVerifier(ctx, w, snapshotfs.VerifierOptions{VerifyFilesPercent: 100})

		walker, err := snapshotfs.NewTreeWalker(ctx, snapshotfs.TreeWalkerOptions{
			EntryCallback: func(ctx context.Context, e fs.Entry, oid object.ID, entryPath string) error {
				if e.IsDir() {
					return nil
				}

				files.Add(1)

				return verifier.VerifyFile(ctx, oid, entryPath, e.Size())
			},
		})
		if err != nil {
			return err
		}

		defer walker.Close(ctx)

		for _, man := range manifests {
			root, err := snapshotfs.SnapshotRoot(w, man)
			if err != nil {
				return err
			}

			if err := walker.Process(ctx, root, "/"); err != nil {
				return err
			}
		}

		return nil
	})

	return int(files.Load()), err
}
