//go:build !darwin

package daemon

import "os"

type watchFileStamp struct{ leaf ignoredLeafID }

func readStamp(os.FileInfo, os.FileInfo) watchFileStamp { return watchFileStamp{} }

func isAccessOnly(os.FileInfo, watchFileStamp) bool { return false }
