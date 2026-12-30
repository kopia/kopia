package cli

import (
	"context"

	"github.com/pkg/errors"

	"github.com/kopia/kopia/repo"
	"github.com/kopia/kopia/repo/blob"
	"github.com/kopia/kopia/repo/content"
	"github.com/kopia/kopia/snapshot"
	"github.com/kopia/kopia/snapshot/snapshotfs"
)

type commandSnapshotFixInvalidFiles struct {
	common commonRewriteSnapshots

	verifyFilesPercent float64
	verifier           *snapshotfs.Verifier

	invalidFileHandling string

	failedFileCallback snapshotfs.RewriteFailedEntryCallback
}

func (c *commandSnapshotFixInvalidFiles) setup(svc appServices, parent commandParent) {
	cmd := parent.Command("invalid-files", "Remove references to any invalid (unreadable) files from snapshots.")
	c.common.setup(svc, cmd)

	cmd.Flag("invalid-file-handling", "How to handle invalid files").Default(invalidEntryStub).EnumVar(&c.invalidFileHandling, invalidEntryFail, invalidEntryStub, invalidEntryKeep, invalidEntryRemove)
	cmd.Flag("verify-files-percent", "Verify a percentage of files by fully downloading them [0.0 .. 100.0]").Default("0").Float64Var(&c.verifyFilesPercent)

	cmd.Action(svc.repositoryWriterActionWithMaintenance(c.run))
}

func (c *commandSnapshotFixInvalidFiles) rewriteEntry(ctx context.Context, pathFromRoot string, ent *snapshot.DirEntry) (*snapshot.DirEntry, error) {
	if ent.Type != snapshot.EntryTypeDirectory {
		if err := c.verifier.VerifyFile(ctx, ent.ObjectID, pathFromRoot, ent.FileSize); err != nil {
			log(ctx).Warnf("removing invalid file %v due to: %v", pathFromRoot, err)

			return c.failedFileCallback(ctx, pathFromRoot, ent, err)
		}
	}

	return ent, nil
}

func (c *commandSnapshotFixInvalidFiles) run(ctx context.Context, rep repo.RepositoryWriter) error {
	// Detecting unreadable entries must read the repository copy, not the
	// local cache, otherwise a cached directory or file looks intact even
	// when its pack is missing from the repository.
	ctx = content.WithCacheBypass(ctx)

	c.failedFileCallback = failedEntryCallback(rep, c.invalidFileHandling)

	opts := snapshotfs.VerifierOptions{
		VerifyFilesPercent: c.verifyFilesPercent,
	}

	if dr, ok := rep.(repo.DirectRepository); ok {
		blobMap, err := blob.ReadBlobMap(ctx, dr.BlobReader())
		if err != nil {
			return errors.Wrap(err, "unable to read blob map")
		}

		opts.BlobMap = blobMap
	}

	c.verifier = snapshotfs.NewVerifier(ctx, rep, opts)

	return c.common.rewriteMatchingSnapshots(ctx, rep, c.rewriteEntry)
}
