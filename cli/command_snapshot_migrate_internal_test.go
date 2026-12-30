package cli

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/internal/mockfs"
	"github.com/kopia/kopia/internal/repotesting"
	"github.com/kopia/kopia/snapshot"
	"github.com/kopia/kopia/snapshot/policy"
	"github.com/kopia/kopia/snapshot/upload"
)

func TestMigrateSingleSourceSnapshotDisablesOSSnapshots(t *testing.T) {
	t.Parallel()

	ctx, srcEnv := repotesting.NewEnvironment(t, repotesting.FormatNotImportant)
	_, dstEnv := repotesting.NewEnvironment(t, repotesting.FormatNotImportant)

	sourceInfo := snapshot.SourceInfo{
		Host:     "test-host",
		UserName: "test-user",
		Path:     "/some/source",
	}

	sourceDir := mockfs.NewDirectory()
	sourceDir.AddFile("hello.txt", []byte("hello world"), 0o600)

	srcPolicyTree, err := policy.TreeForSource(ctx, srcEnv.RepositoryWriter, sourceInfo)
	require.NoError(t, err)

	srcUploader := upload.NewUploader(srcEnv.RepositoryWriter)
	srcManifest, err := srcUploader.Upload(ctx, sourceDir, srcPolicyTree, sourceInfo)
	require.NoError(t, err)

	_, err = snapshot.SaveSnapshot(ctx, srcEnv.RepositoryWriter, srcManifest)
	require.NoError(t, err)
	require.NoError(t, srcEnv.RepositoryWriter.Flush(ctx))

	// Configure destination repository with OS snapshots enabled (always).
	dstPolicy := *policy.DefaultPolicy
	dstPolicy.OSSnapshotPolicy.VolumeShadowCopy.Enable = policy.NewOSSnapshotMode(policy.OSSnapshotAlways)
	require.NoError(t, policy.SetPolicy(ctx, dstEnv.RepositoryWriter, policy.GlobalPolicySourceInfo, &dstPolicy))

	var cmd commandSnapshotMigrate

	dstUploader := upload.NewUploader(dstEnv.RepositoryWriter)
	require.False(t, dstUploader.DisableOSSnapshots)

	err = cmd.migrateSingleSourceSnapshot(ctx, dstUploader, srcEnv.Repository, dstEnv.RepositoryWriter, sourceInfo, srcManifest)
	require.NoError(t, err)
	require.True(t, dstUploader.DisableOSSnapshots)

	migrated, err := snapshot.ListSnapshots(ctx, dstEnv.RepositoryWriter, sourceInfo)
	require.NoError(t, err)
	require.Len(t, migrated, 1)
	require.Equal(t, srcManifest.StartTime, migrated[0].StartTime)
	require.Equal(t, srcManifest.RootObjectID(), migrated[0].RootObjectID())
}
