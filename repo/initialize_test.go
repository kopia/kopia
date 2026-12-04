package repo_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/internal/repotesting"
	"github.com/kopia/kopia/repo/format"
)

// A repository created without an explicit version gets CurrentWriteVersion, the rollout switch for v4.
func TestInitialize_DefaultFormatVersion(t *testing.T) {
	ctx, env := repotesting.NewEnvironment(t, 0)

	mp, err := env.RepositoryWriter.ContentReader().ContentFormat().GetMutableParameters(ctx)
	require.NoError(t, err)
	require.Equal(t, format.CurrentWriteVersion, mp.Version)
}

// An explicitly requested version within the supported write range is kept as is.
func TestInitialize_ExplicitFormatVersion(t *testing.T) {
	for v := format.MinSupportedWriteVersion; v <= format.MaxSupportedWriteVersion; v++ {
		t.Run(fmt.Sprintf("v%d", v), func(t *testing.T) {
			ctx, env := repotesting.NewEnvironment(t, v)

			mp, err := env.RepositoryWriter.ContentReader().ContentFormat().GetMutableParameters(ctx)
			require.NoError(t, err)
			require.Equal(t, v, mp.Version)
		})
	}
}
