package restore

// archiveEntryPath returns the path to use for an entry inside zip/tar/tgz output.
// The restore root is copied with an empty relative path; for files and symlinks
// that path must be replaced with the entry name.
func archiveEntryPath(relativePath, entryName string) string {
	if relativePath != "" {
		return relativePath
	}

	return entryName
}
