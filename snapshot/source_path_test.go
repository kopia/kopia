package snapshot_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/snapshot"
)

func TestNormalizeSourcePath_WindowsDriveLetter(t *testing.T) {
	t.Parallel()

	cases := []struct {
		in   string
		want string
	}{
		{`C:\BackupSource`, `C:\BackupSource`},
		{`c:\BackupSource`, `C:\BackupSource`},
		{`C:/BackupSource`, `C:/BackupSource`},
		{`c:/BackupSource`, `C:/BackupSource`},
		{`\\?\c:\BackupSource`, `\\?\C:\BackupSource`},
		{`\\?\C:\BackupSource`, `\\?\C:\BackupSource`},
		// Unix paths must not change.
		{`/home/user/BackupSource`, `/home/user/BackupSource`},
		{`/HOME/user`, `/HOME/user`},
		{``, ``},
	}

	for _, tc := range cases {
		got := snapshot.NormalizeSourcePath(tc.in)
		require.Equal(t, tc.want, got, "NormalizeSourcePath(%q)", tc.in)
	}
}

func TestParseSourceInfo_NormalizesWindowsDriveLetterInRemotePath(t *testing.T) {
	t.Parallel()

	cases := []struct {
		path string
		want string
	}{
		{`user@host:C:\BackupSource`, `C:\BackupSource`},
		{`user@host:c:\BackupSource`, `C:\BackupSource`},
		{`user@host:c:/BackupSource`, `C:/BackupSource`},
	}

	for _, tc := range cases {
		got, err := snapshot.ParseSourceInfo(tc.path, "default-host", "default-user")
		require.NoError(t, err)
		require.Equal(t, tc.want, got.Path, "path from ParseSourceInfo(%q)", tc.path)
	}
}

func TestParseSourceInfo_SameSourceForDriveLetterCasing(t *testing.T) {
	t.Parallel()

	upper, err := snapshot.ParseSourceInfo(`user@windows-pc:C:\BackupSource`, "default-host", "default-user")
	require.NoError(t, err)

	lower, err := snapshot.ParseSourceInfo(`user@windows-pc:c:\BackupSource`, "default-host", "default-user")
	require.NoError(t, err)

	require.Equal(t, upper, lower)
}