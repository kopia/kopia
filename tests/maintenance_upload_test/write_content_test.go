package maintenance_upload_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/repo/content"
)

// A content that is marked deleted is read and then written again with the same bytes.
// Afterwards the content must not be marked deleted.
func TestWriteContent_DeletedContentIsWrittenAgain(t *testing.T) {
	contents := []struct {
		name   string
		prefix content.IDPrefix
		size   int
	}{
		{name: "metadata", prefix: "k", size: 32},
		{name: "data", prefix: "", size: 64 << 10},
		{name: "small data", prefix: "", size: 32},
	}

	for _, c := range []connection{viaAPIServer, direct} {
		t.Run(string(c), func(t *testing.T) {
			for _, tc := range contents {
				t.Run(tc.name, func(t *testing.T) {
					s := newScenario(t)
					data := randomBytes(1, tc.size)

					id := s.writeDeletedContent(t, data, tc.prefix)
					require.True(t, s.isMarkedDeleted(t, id), "the content must be marked deleted before it is written again")

					// Test state is initialized with a direct repo connection so the server
					// may not see it immediately. Advance time so the server will refresh
					// its index.
					s.ft.Advance(2 * time.Hour)

					written := s.readThenWriteContent(t, c, id, data, tc.prefix)
					require.Equal(t, id, written)

					require.False(t, s.isMarkedDeleted(t, id), "the content is still marked deleted after it was written again")
				})
			}
		})
	}
}
