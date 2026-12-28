package localfs

import (
	"syscall"
)

func platformSpecificBirthTimeFromStat(stat *syscall.Stat_t, _ string) int64 {
	// FreeBSD has Birthtimespec field (similar to macOS)
	// the field sizes depend on the architecture
	return int64(stat.Birthtimespec.Sec)*1e9 + int64(stat.Birthtimespec.Nsec) //nolint:unconvert
}
