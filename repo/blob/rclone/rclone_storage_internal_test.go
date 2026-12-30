//go:build !no_extra_providers

package rclone

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/repo/blob"
)

type fakeStorage struct {
	blob.Storage

	getBlobErrs     []error
	getMetadataErrs []error
	getBlobCalls    atomic.Int32
	getMetaCalls    atomic.Int32
}

func (f *fakeStorage) GetBlob(_ context.Context, _ blob.ID, _, _ int64, _ blob.OutputBuffer) error {
	n := int(f.getBlobCalls.Add(1)) - 1
	if n < len(f.getBlobErrs) {
		return f.getBlobErrs[n]
	}

	return nil
}

func (f *fakeStorage) GetMetadata(_ context.Context, _ blob.ID) (blob.Metadata, error) {
	n := int(f.getMetaCalls.Add(1)) - 1
	if n < len(f.getMetadataErrs) {
		return blob.Metadata{}, f.getMetadataErrs[n]
	}

	return blob.Metadata{}, nil
}

func newTestStorage(t *testing.T, fake *fakeStorage) (*rcloneStorage, *atomic.Int32) {
	t.Helper()

	var forgets atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/vfs/forget", r.URL.Path)
		forgets.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("{}"))
	}))
	t.Cleanup(srv.Close)

	return &rcloneStorage{
		Storage:                 fake,
		remoteControlHTTPClient: srv.Client(),
		remoteControlAddr:       srv.URL + "/",
	}, &forgets
}

func TestGetBlobDoesNotForgetOnSuccess(t *testing.T) {
	fake := &fakeStorage{}
	st, forgets := newTestStorage(t, fake)

	require.NoError(t, st.GetBlob(context.Background(), "b1", 0, -1, nil))
	require.Equal(t, int32(1), fake.getBlobCalls.Load())
	require.Equal(t, int32(0), forgets.Load(), "successful read must not flush the dir cache")
}

func TestGetBlobForgetsAndRetriesOnceOnNotFound(t *testing.T) {
	fake := &fakeStorage{getBlobErrs: []error{blob.ErrBlobNotFound}}
	st, forgets := newTestStorage(t, fake)

	require.NoError(t, st.GetBlob(context.Background(), "b1", 0, -1, nil))
	require.Equal(t, int32(2), fake.getBlobCalls.Load())
	require.Equal(t, int32(1), forgets.Load())
}

func TestGetMetadataDoesNotForgetOnSuccess(t *testing.T) {
	fake := &fakeStorage{}
	st, forgets := newTestStorage(t, fake)

	_, err := st.GetMetadata(context.Background(), "b1")
	require.NoError(t, err)
	require.Equal(t, int32(0), forgets.Load(), "successful read must not flush the dir cache")
}

func TestGetMetadataForgetsAndRetriesOnceOnNotFound(t *testing.T) {
	fake := &fakeStorage{getMetadataErrs: []error{blob.ErrBlobNotFound}}
	st, forgets := newTestStorage(t, fake)

	_, err := st.GetMetadata(context.Background(), "b1")
	require.NoError(t, err)
	require.Equal(t, int32(2), fake.getMetaCalls.Load())
	require.Equal(t, int32(1), forgets.Load())
}
