package azure

import (
	"encoding/base64"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	azblobblob "github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/internal/clock"
	"github.com/kopia/kopia/internal/testlogging"
	"github.com/kopia/kopia/repo/blob"
)

func TestUserAgent(t *testing.T) {
	ctx := testlogging.Context(t)
	container := "testContainer"
	storageAccount := "testAccount"
	storageKey := base64.StdEncoding.EncodeToString([]byte("testKey"))

	var seenKopiaUserAgent atomic.Bool

	handler := func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.Header.Get("User-Agent"), blob.ApplicationID) {
			seenKopiaUserAgent.Store(true)
		}

		w.WriteHeader(http.StatusOK)
		w.Write([]byte("test"))
	}

	server := httptest.NewServer(http.HandlerFunc(handler))
	t.Cleanup(server.Close)

	opt := &Options{
		Container:      container,
		StorageAccount: storageAccount,
		StorageKey:     storageKey,
		DoNotUseTLS:    true,
	}
	serverURL, err := url.Parse(server.URL)
	require.NoError(t, err)

	client, err := getAZService(opt, serverURL.Host)
	require.NoError(t, err)
	require.NotNil(t, client)

	raw := &azStorage{
		Options:   *opt,
		container: opt.Container,
		service:   client,
	}

	// Test that the User-Agent is set correctly by calling ListBlobs.
	nonExistentPrefix := fmt.Sprintf("kopia-azure-storage-initializing-%v", clock.Now().UnixNano())
	err = raw.ListBlobs(ctx, blob.ID(nonExistentPrefix), func(_ blob.Metadata) error {
		return nil
	})
	require.Error(t, err)

	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		require.True(collect, seenKopiaUserAgent.Load())
	}, time.Minute, 100*time.Millisecond)
}

func TestLockedConstValue(t *testing.T) {
	require.EqualValuesf(t, blob.Locked, azblobblob.ImmutabilityPolicySettingLocked,
		"blob.Locked const must match Azure's equivalent ImmutabilityPolicySettingLocked")
}

// newStorageWithoutBlobList returns storage backed by a server that answers
// list requests with a successful response that has no list of blobs, as a
// queue or table endpoint does.
func newStorageWithoutBlobList(t *testing.T) *azStorage {
	t.Helper()

	handler := func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`<?xml version="1.0" encoding="utf-8"?><EnumerationResults></EnumerationResults>`))
	}

	server := httptest.NewServer(http.HandlerFunc(handler))
	t.Cleanup(server.Close)

	opt := &Options{
		Container:      "testContainer",
		StorageAccount: "testAccount",
		StorageKey:     base64.StdEncoding.EncodeToString([]byte("testKey")),
		DoNotUseTLS:    true,
	}

	serverURL, err := url.Parse(server.URL)
	require.NoError(t, err)

	client, err := getAZService(opt, serverURL.Host)
	require.NoError(t, err)

	return &azStorage{
		Options:   *opt,
		container: opt.Container,
		service:   client,
	}
}

func TestListBlobs_ResponseWithoutBlobList(t *testing.T) {
	ctx := testlogging.Context(t)
	st := newStorageWithoutBlobList(t)

	err := st.ListBlobs(ctx, "prefix", func(_ blob.Metadata) error {
		return nil
	})
	require.ErrorIs(t, err, errNoBlobList)
}

func TestListBlobVersions_ResponseWithoutBlobList(t *testing.T) {
	ctx := testlogging.Context(t)
	st := &azPointInTimeStorage{azStorage: *newStorageWithoutBlobList(t)}

	err := st.listBlobVersions(ctx, "prefix", func(_ versionMetadata) error {
		return nil
	})
	require.ErrorIs(t, err, errNoBlobList)
}
