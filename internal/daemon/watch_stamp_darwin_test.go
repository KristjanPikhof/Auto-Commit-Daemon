package daemon

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/fsnotify/fsnotify"
)

func TestWatchBatchIgnoresAccessTimeButKeepsEdits(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "saved.txt")
	if err := os.WriteFile(path, []byte("saved"), 0o644); err != nil {
		t.Fatal(err)
	}
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	stamp := watchStamp(info)
	if stamp.leaf.inode == 0 {
		t.Fatal("expected a single-link regular file")
	}
	// Reproduce a timestamp reported before a read updated access time.
	stamp.atime.Sec--
	reads := map[string]watchFileStamp{"saved.txt": stamp}
	batch := map[string]fsnotify.Op{path: fsnotify.Chmod}
	if !quietWatchBatch(t.Context(), dir, batch, nil, reads) {
		t.Fatal("access-time update should stay quiet")
	}
	batch[path] |= fsnotify.Write
	if quietWatchBatch(t.Context(), dir, batch, nil, reads) {
		t.Fatal("combined write must wake protection")
	}
	batch[path] = fsnotify.Chmod
	if err := os.Chmod(path, 0o755); err != nil {
		t.Fatal(err)
	}
	if quietWatchBatch(t.Context(), dir, batch, nil, reads) {
		t.Fatal("mode change must wake protection")
	}
	// A stale content proof must fail even when the file size and mtime
	// are restored by a tool after an edit.
	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("edits"), 0o644); err != nil {
		t.Fatal(err)
	}
	atime := info.Sys().(*syscall.Stat_t).Atimespec
	if err := os.Chtimes(path, time.Unix(atime.Sec, atime.Nsec), info.ModTime()); err != nil {
		t.Fatal(err)
	}
	if quietWatchBatch(t.Context(), dir, batch, nil, reads) {
		t.Fatal("edited contents must wake protection")
	}
}
