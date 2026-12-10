package format

import (
	"context"

	"github.com/pkg/errors"

	"github.com/kopia/kopia/internal/gather"
	"github.com/kopia/kopia/internal/retry"
	"github.com/kopia/kopia/repo/blob"
)

// passwordChangeRecoveryAttempts limits the attempts to make `kopia.repository` and
// `kopia.blobcfg` readable with the same password after a failed password change.
const passwordChangeRecoveryAttempts = 5

// ChangePassword changes the repository password and rewrites
// `kopia.repository` & `kopia.blobcfg`.
//
// Both blobs are encrypted with a key derived from the password, and they are written one
// after the other. When a write fails, ChangePassword rewrites `kopia.blobcfg` so that it can be
// decrypted with the same password as the `kopia.repository` blob that is on storage. A failed
// write may still have been stored, so that blob is read back instead of being assumed to be
// unchanged. If it turns out to use the new password, the change is completed and no error is
// returned.
func (m *Manager) ChangePassword(ctx context.Context, newPassword string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if !m.repoConfig.EnablePasswordChange {
		return errors.New("password changes are not supported for repositories created using Kopia v0.8 or older")
	}

	newFormatEncryptionKey, err := m.j.DeriveFormatEncryptionKeyFromPassword(newPassword)
	if err != nil {
		return errors.Wrap(err, "unable to derive master key")
	}

	// the manager keeps using the current password until both blobs have been written.
	newJ := *m.j

	if err := newJ.EncryptRepositoryConfig(m.repoConfig, newFormatEncryptionKey); err != nil {
		return errors.Wrap(err, "unable to encrypt format bytes")
	}

	// the blobs on storage may change even when a write below fails.
	defer m.cache.Remove(ctx, []blob.ID{KopiaRepositoryBlobID, KopiaBlobCfgBlobID})

	if err := newJ.WriteBlobCfgBlob(ctx, m.blobs, m.blobCfgBlob, newFormatEncryptionKey); err != nil {
		return m.recoverFromFailedPasswordChangeLocked(ctx, &newJ, newFormatEncryptionKey, newPassword, errors.Wrap(err, "unable to write blobcfg blob"))
	}

	if err := newJ.WriteKopiaRepositoryBlob(ctx, m.blobs, m.blobCfgBlob); err != nil {
		return m.recoverFromFailedPasswordChangeLocked(ctx, &newJ, newFormatEncryptionKey, newPassword, errors.Wrap(err, "unable to write format blob"))
	}

	m.setFormatPasswordLocked(&newJ, newFormatEncryptionKey, newPassword)

	return nil
}

// recoverFromFailedPasswordChangeLocked rewrites `kopia.blobcfg` with the key that decrypts the
// `kopia.repository` blob on storage, so that the repository can be opened with either the old
// or the new password, but never with neither of them.
//
// +checklocks:m.mu
func (m *Manager) recoverFromFailedPasswordChangeLocked(ctx context.Context, newJ *KopiaRepositoryJSON, newFormatEncryptionKey []byte, newPassword string, writeErr error) error {
	// the repository must not be left half-changed, also when the caller has been canceled.
	ctx = context.WithoutCancel(ctx)

	oldJ, oldFormatEncryptionKey, blobCfg := m.j, m.formatEncryptionKey, m.blobCfgBlob

	newPasswordInUse, err := retry.WithExponentialBackoffMaxRetries(ctx, passwordChangeRecoveryAttempts, "restore blobcfg after a failed password change", func() (bool, error) {
		return alignBlobCfgWithStoredFormatBlob(ctx, m.blobs, blobCfg, oldJ, oldFormatEncryptionKey, newJ, newFormatEncryptionKey)
	}, retry.Always)
	if err != nil {
		return errors.Wrapf(writeErr, "password change failed and could not be rolled back, %v and %v may now require different passwords (%v)",
			KopiaRepositoryBlobID, KopiaBlobCfgBlobID, err)
	}

	if !newPasswordInUse {
		return errors.Wrap(writeErr, "password was not changed")
	}

	log(ctx).Warnf("password changed, although writing a format blob reported an error: %v", writeErr)

	m.setFormatPasswordLocked(newJ, newFormatEncryptionKey, newPassword)

	return nil
}

// alignBlobCfgWithStoredFormatBlob reads the `kopia.repository` blob from storage, rewrites
// `kopia.blobcfg` with the key that decrypts it and verifies the result. It reports whether
// the stored format blob uses the new key.
func alignBlobCfgWithStoredFormatBlob(ctx context.Context, st blob.Storage, blobCfg BlobStorageConfiguration, oldJ *KopiaRepositoryJSON, oldFormatEncryptionKey []byte, newJ *KopiaRepositoryJSON, newFormatEncryptionKey []byte) (bool, error) {
	stored, err := readUncachedBlob(ctx, st, KopiaRepositoryBlobID)
	if err != nil {
		return false, err
	}

	storedJ, err := ParseKopiaRepositoryJSON(stored)
	if err != nil {
		return false, errors.Wrap(err, "unable to parse format blob")
	}

	j, key, newPasswordInUse := oldJ, oldFormatEncryptionKey, false

	if _, err := storedJ.decryptRepositoryConfig(newFormatEncryptionKey); err == nil {
		j, key, newPasswordInUse = newJ, newFormatEncryptionKey, true
	} else if _, err := storedJ.decryptRepositoryConfig(oldFormatEncryptionKey); err != nil {
		return false, errors.New("the stored format blob can be decrypted with neither the old nor the new password")
	}

	if err := j.WriteBlobCfgBlob(ctx, st, blobCfg, key); err != nil {
		return false, err
	}

	storedBlobCfg, err := readUncachedBlob(ctx, st, KopiaBlobCfgBlobID)
	if err != nil {
		return false, err
	}

	if _, err := deserializeBlobCfgBytes(j, storedBlobCfg, key); err != nil {
		return false, errors.Wrap(err, "verify rewritten blobcfg blob")
	}

	return newPasswordInUse, nil
}

func readUncachedBlob(ctx context.Context, st blob.Storage, blobID blob.ID) ([]byte, error) {
	var b gather.WriteBuffer
	defer b.Close()

	if err := st.GetBlob(ctx, blobID, 0, -1, &b); err != nil {
		return nil, errors.Wrapf(err, "error getting %s blob", blobID)
	}

	return b.ToByteSlice(), nil
}

// +checklocks:m.mu
func (m *Manager) setFormatPasswordLocked(j *KopiaRepositoryJSON, formatEncryptionKey []byte, password string) {
	m.j = j
	m.formatEncryptionKey = formatEncryptionKey
	m.password = password
}
