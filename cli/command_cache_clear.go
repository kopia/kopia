package cli

import (
	"context"
	"os"
	"path/filepath"

	"github.com/pkg/errors"

	"github.com/kopia/kopia/internal/cachedir"
	"github.com/kopia/kopia/internal/retry"
	"github.com/kopia/kopia/repo"
)

type commandCacheClear struct {
	partial string

	svc appServices
}

func (c *commandCacheClear) setup(svc appServices, parent commandParent) {
	cmd := parent.Command("clear", "Clears the cache")
	cmd.Flag("partial", "Specifies the cache to clear").EnumVar(&c.partial, "contents", "indexes", "metadata", "own-writes", "blob-list")
	cmd.Action(svc.repositoryReaderAction(c.run))

	c.svc = svc
}

func (c *commandCacheClear) run(ctx context.Context, rep repo.Repository) error {
	opts, err := repo.GetCachingOptions(ctx, c.svc.repositoryConfigFileName())
	if err != nil {
		return errors.Wrap(err, "error getting caching options")
	}

	d := opts.CacheDirectory
	if d == "" {
		return errors.New("caching not enabled")
	}

	// close repository before removing cache
	if err := rep.Close(ctx); err != nil {
		return errors.Wrap(err, "unable to close repository")
	}

	if c.partial == "" {
		return clearCacheDirectory(ctx, d)
	}

	return clearCacheSubdirectory(ctx, filepath.Join(d, c.partial))
}

// clearCacheDirectory removes cached files from the cache root directory while
// preserving top-level cache subdirectories (e.g. contents, metadata, indexes,
// own-writes, blob-list, index-blobs, server-contents) and CACHEDIR.TAG so
// active filesystem.Storage instances do not fail with ErrTopLevelDirectoryNotFound.
func clearCacheDirectory(ctx context.Context, d string) error {
	log(ctx).Infof("Clearing cache directory: %v.", d)

	entries, err := os.ReadDir(d)
	if os.IsNotExist(err) {
		return nil
	}

	if err != nil {
		return errors.Wrap(err, "error reading cache directory")
	}

	for _, ent := range entries {
		p := filepath.Join(d, ent.Name())

		if ent.IsDir() {
			if err := clearDirectoryContents(ctx, p); err != nil {
				return err
			}

			continue
		}

		if ent.Name() == cachedir.CacheDirMarkerFile {
			continue
		}

		if err := removeFileWithRetry(ctx, p); err != nil {
			return err
		}
	}

	return nil
}

// clearCacheSubdirectory removes all cached contents inside a cache subdirectory
// while keeping the subdirectory itself in place.
func clearCacheSubdirectory(ctx context.Context, d string) error {
	log(ctx).Infof("Clearing cache directory: %v.", d)

	return clearDirectoryContents(ctx, d)
}

func clearDirectoryContents(ctx context.Context, d string) error {
	entries, err := os.ReadDir(d)
	if os.IsNotExist(err) {
		return nil
	}

	if err != nil {
		return errors.Wrap(err, "error reading cache directory")
	}

	for _, ent := range entries {
		p := filepath.Join(d, ent.Name())

		if ent.IsDir() {
			if err := clearDirectoryContents(ctx, p); err != nil {
				return err
			}

			if err := removeEmptyDirWithRetry(ctx, p); err != nil {
				return err
			}

			continue
		}

		if err := removeFileWithRetry(ctx, p); err != nil {
			return err
		}
	}

	return nil
}

func removeFileWithRetry(ctx context.Context, p string) error {
	err := retry.WithExponentialBackoffNoValue(ctx, "delete cache", func() error {
		if rmErr := os.Remove(p); rmErr != nil && !os.IsNotExist(rmErr) {
			return errors.Wrap(rmErr, "error removing file")
		}

		return nil
	}, retry.Always)
	if err != nil {
		return errors.Wrap(err, "error removing cache file")
	}

	return nil
}

func removeEmptyDirWithRetry(ctx context.Context, p string) error {
	err := retry.WithExponentialBackoffNoValue(ctx, "delete cache", func() error {
		rmErr := os.Remove(p)
		if rmErr == nil || os.IsNotExist(rmErr) {
			return nil
		}

		// If a concurrent writer created new entries inside this shard directory,
		// leave the directory in place instead of failing.
		if entries, readErr := os.ReadDir(p); readErr == nil && len(entries) > 0 {
			return nil
		}

		return errors.Wrap(rmErr, "error removing directory")
	}, retry.Always)
	if err != nil {
		return errors.Wrap(err, "error removing cache subdirectory")
	}

	return nil
}
