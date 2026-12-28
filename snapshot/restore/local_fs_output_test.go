package restore

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/fs/virtualfs"
)

func TestShouldUpdateTimes(t *testing.T) {
	var (
		none  time.Time
		mtime = time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC)
		older = mtime.Add(-time.Hour)
	)

	cases := []struct {
		name        string
		output      FilesystemOutput
		remoteBtime time.Time
		remoteMtime time.Time
		want        bool
	}{
		{name: "same times", remoteBtime: mtime, remoteMtime: mtime},
		{name: "different mtime", remoteBtime: mtime, remoteMtime: older, want: true},
		{name: "different mtime without birth time", remoteBtime: none, remoteMtime: older, want: true},
		{name: "no birth time in snapshot", remoteBtime: none, remoteMtime: mtime},
		{name: "different birth time", remoteBtime: older, remoteMtime: mtime, want: SupportsBirthTimeRestore()},
		{name: "birth time skipped", output: FilesystemOutput{SkipBirthTime: true}, remoteBtime: older, remoteMtime: mtime},
		{name: "times skipped", output: FilesystemOutput{SkipTimes: true}, remoteBtime: older, remoteMtime: older},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			local := virtualfs.StreamingFileWithBirthTimeFromReader("f", mtime, mtime, nil)
			remote := virtualfs.StreamingFileWithBirthTimeFromReader("f", tc.remoteBtime, tc.remoteMtime, nil)

			require.Equal(t, tc.want, tc.output.shouldUpdateTimes(local, remote))
		})
	}
}
