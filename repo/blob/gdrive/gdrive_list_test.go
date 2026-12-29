//go:build !no_extra_providers

package gdrive

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	drive "google.golang.org/api/drive/v3"
	"google.golang.org/api/option"

	"github.com/kopia/kopia/internal/testlogging"
	"github.com/kopia/kopia/repo/blob"
)

// newFakeDrive returns storage backed by a server that lists the given pages of file names
// regardless of the query, because Drive can return names that don't match the prefix.
func newFakeDrive(t *testing.T, pages [][]string) *gdriveStorage {
	t.Helper()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if q := r.URL.Query().Get("q"); !strings.Contains(q, "trashed = false") {
			t.Errorf("query includes trashed files: %v", q)
		}

		page := 0

		if tok := r.URL.Query().Get("pageToken"); tok != "" {
			var err error

			page, err = strconv.Atoi(tok)
			if err != nil || page < 0 || page >= len(pages) {
				t.Errorf("invalid page token %q", tok)
				http.Error(w, "invalid page token", http.StatusBadRequest)

				return
			}
		}

		resp := &drive.FileList{}

		for _, n := range pages[page] {
			resp.Files = append(resp.Files, &drive.File{
				Name:         n,
				Id:           "id-" + n,
				Size:         1,
				ModifiedTime: "2026-01-02T03:04:05Z",
			})
		}

		if page+1 < len(pages) {
			resp.NextPageToken = strconv.Itoa(page + 1)
		}

		w.Header().Set("Content-Type", "application/json")

		if err := json.NewEncoder(w).Encode(resp); err != nil {
			t.Errorf("unable to write response: %v", err)
		}
	}))
	t.Cleanup(srv.Close)

	svc, err := drive.NewService(testlogging.Context(t),
		option.WithEndpoint(srv.URL), option.WithHTTPClient(srv.Client()))
	require.NoError(t, err)

	return &gdriveStorage{
		client:      svc.Files,
		folderID:    "folder",
		fileIDCache: newFileIDCache(),
	}
}

func TestListBlobs_SkipsOnlyNonMatchingNames(t *testing.T) {
	t.Parallel()

	pages := [][]string{
		{"xn0_a", "xn1_a", "xn0_b", "xn0_c"},
		{"xn1_b", "xn0_d"},
		{"xn0_e"},
	}

	for _, prefix := range []blob.ID{"", "x", "xn", "xn0_", "xn1_", "q"} {
		t.Run("prefix="+string(prefix), func(t *testing.T) {
			t.Parallel()

			var want []blob.ID

			for _, p := range pages {
				for _, n := range p {
					if strings.HasPrefix(n, string(prefix)) {
						want = append(want, blob.ID(n))
					}
				}
			}

			got, err := blob.ListAllBlobs(testlogging.Context(t), newFakeDrive(t, pages), prefix)
			require.NoError(t, err)
			require.ElementsMatch(t, want, blob.IDsFromMetadata(got))
		})
	}
}
