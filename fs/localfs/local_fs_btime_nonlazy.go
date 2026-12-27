//go:build !linux

package localfs

// lazyBirthTime returns 0: these platforms get birth time, if any, with the file info.
func lazyBirthTime(_ string) int64 {
	return 0
}
