package cli

import (
	"testing"

	"github.com/alecthomas/kingpin/v2"
	"github.com/stretchr/testify/require"
)

func TestStorageGCSFlags(t *testing.T) {
	t.Parallel()

	var f storageGCSFlags

	app := kingpin.New("kopia", "")
	cmd := app.Command("gcs", "")

	f.Setup(nil, cmd)

	_, err := app.Parse([]string{
		"gcs",
		"--bucket", "my-bucket",
		"--endpoint", "https://storage.s3nsapis.fr/storage/v1/",
		"--universe-domain", "s3nsapis.fr",
	})
	require.NoError(t, err)
	require.Equal(t, "my-bucket", f.options.BucketName)
	require.Equal(t, "https://storage.s3nsapis.fr/storage/v1/", f.options.Endpoint)
	require.Equal(t, "s3nsapis.fr", f.options.UniverseDomain)
}
