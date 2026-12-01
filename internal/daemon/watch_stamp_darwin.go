package daemon

import (
	"os"
	"syscall"
	"time"
)

type watchFileStamp struct {
	leaf  ignoredLeafID
	mode  os.FileMode
	size  int64
	mtime time.Time
	ctime syscall.Timespec
	atime syscall.Timespec
}

func watchStamp(info os.FileInfo) watchFileStamp {
	leaf := singleLinkLeaf(info)
	if leaf.inode == 0 {
		return watchFileStamp{}
	}
	stat := info.Sys().(*syscall.Stat_t)
	return watchFileStamp{leaf: leaf, mode: info.Mode(), size: info.Size(), mtime: info.ModTime(), ctime: stat.Ctimespec, atime: stat.Atimespec}
}

// macOS can defer access-time updates until the reading descriptor closes.
func readStamp(before, after os.FileInfo) watchFileStamp {
	stamp, checked := watchStamp(before), watchStamp(after)
	checked.atime = stamp.atime
	if stamp != checked {
		return watchFileStamp{}
	}
	return stamp
}

func isAccessOnly(info os.FileInfo, previous watchFileStamp) bool {
	current := watchStamp(info)
	if current.atime == previous.atime {
		return false
	}
	current.atime = previous.atime
	return current == previous
}
