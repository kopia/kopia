package snapshot

import (
	"strings"
)

const extendedPathPrefix = `\\?\`

// NormalizeSourcePath canonicalizes Windows source path strings for snapshot identity
// purposes. Windows paths that differ only in drive-letter casing map to the same
// normalized form. Unix paths are left unchanged so case-sensitive filesystems keep
// distinct identities.
func NormalizeSourcePath(path string) string {
	if path == "" {
		return path
	}

	if strings.HasPrefix(path, extendedPathPrefix) {
		return extendedPathPrefix + normalizeDriveLetterPrefix(path[len(extendedPathPrefix):])
	}

	return normalizeDriveLetterPrefix(path)
}

func normalizeDriveLetterPrefix(path string) string {
	if len(path) < 2 || path[1] != ':' {
		return path
	}

	c := path[0]
	if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') {
		return path
	}

	if c >= 'a' && c <= 'z' {
		return strings.ToUpper(path[:1]) + path[1:]
	}

	return path
}