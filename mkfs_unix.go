//go:build linux

package erofs

import (
	"io/fs"
	"syscall"

	"github.com/erofs/go-erofs/internal/builder"
)

// widenDev widens syscall.Stat_t.Dev (uint32 on mips/mips64, uint64 on most
// other Linux targets) to the uint64 stored in builder.Entry.
func widenDev[T ~uint32 | ~uint64](value T) uint64 {
	return uint64(value)
}

// entryFromSys extracts metadata from info.Sys(). Returns nil if the
// type is not recognized, allowing the caller to use a default.
func entryFromSys(info fs.FileInfo) *builder.Entry {
	switch sys := info.Sys().(type) {
	case *builder.Entry:
		return sys
	case *syscall.Stat_t:
		return &builder.Entry{
			UID:     sys.Uid,
			GID:     sys.Gid,
			Mtime:   uint64(sys.Mtim.Sec),
			MtimeNs: uint32(sys.Mtim.Nsec),
			Nlink:   uint32(sys.Nlink),
			Rdev:    uint32(sys.Rdev),
			Dev:     widenDev(sys.Dev),
			Ino:     sys.Ino,
		}
	default:
		return nil
	}
}
