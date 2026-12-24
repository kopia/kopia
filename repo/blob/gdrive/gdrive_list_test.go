//go:build !no_extra_providers

package gdrive

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	drive "google.golang.org/api/drive/v3"
	"google.golang.org/api/option"

	"github.com/kopia/kopia/internal/testlogging"
	"github.com/kopia/kopia/repo/blob"
)

func TestListBlobsSkipsNonMatchingFiles(t *testing.T) {
	t.Parallel()

	commonPrefix := strings.Repeat("a", maxPrefixLen)
	prefix := blob.ID(commonPrefix + "1")
	wantID := prefix + "bbbbb"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Contains(t, r.URL.Query().Get("q"), "name contains '"+commonPrefix+"'")
		w.Header().Set("Content-Type", "application/json")
		assert.NoError(t, json.NewEncoder(w).Encode(&drive.FileList{
			Files: []*drive.File{
				{Id: "other", Name: commonPrefix + "2bbbbb", ModifiedTime: "2026-01-01T00:00:00Z"},
				{Id: "match", Name: string(wantID), ModifiedTime: "2026-01-01T00:00:00Z"},
			},
		}))
	}))
	defer srv.Close()

	ctx := testlogging.Context(t)
	service, err := drive.NewService(ctx, option.WithEndpoint(srv.URL), option.WithoutAuthentication())
	require.NoError(t, err)

	st := &gdriveStorage{
		client:      service.Files,
		folderID:    "folder",
		fileIDCache: newFileIDCache(),
	}

	var got []blob.ID

	require.NoError(t, st.ListBlobs(ctx, prefix, func(bm blob.Metadata) error {
		got = append(got, bm.BlobID)
		return nil
	}))
	require.Equal(t, []blob.ID{wantID}, got)
}
