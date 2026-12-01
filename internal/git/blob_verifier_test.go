package git

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestBlobVerifierChecksEveryChunkAndReapsGit(t *testing.T) {
	repo := initRepo(t)
	hasher, err := NewBlobHasher(t.Context(), repo)
	if err != nil {
		t.Fatal(err)
	}
	v, err := NewBlobVerifier(t.Context(), repo)
	if err != nil {
		t.Fatal(err)
	}
	for _, content := range []string{"first", "second", "first"} {
		oid, err := hasher.BlobOID([]byte(content))
		if err != nil {
			t.Fatal(err)
		}
		if err := v.Ensure([]DurableBlob{{OID: oid, Content: []byte(content)}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}
	if state := v.cmd.ProcessState; state == nil || !state.Success() {
		t.Fatalf("Git reader was not reaped: %v", state)
	}
}

func TestBlobVerifierRejectsBrokenReaders(t *testing.T) {
	for _, test := range []struct {
		name, body      string
		closesWithError bool
	}{
		{"wrong identity", "echo 'wrong blob'", false},
		{"wrong type", `echo "$id tree"`, false},
		{"truncated", "exit 0", false},
		{"extra row", `echo "$id blob"; echo extra`, true},
		{"failed exit", `echo "$id blob"; exit 1`, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "git"), []byte("#!/bin/sh\nread -r id\n"+test.body+"\n"), 0755); err != nil {
				t.Fatal(err)
			}
			t.Setenv("PATH", dir)
			v, err := NewBlobVerifier(t.Context(), dir)
			if err != nil {
				t.Fatal(err)
			}
			checkErr := v.Ensure([]DurableBlob{{OID: strings.Repeat("a", 40)}})
			closeErr := v.Close()
			if test.closesWithError {
				if checkErr != nil || closeErr == nil {
					t.Fatalf("check=%v close=%v", checkErr, closeErr)
				}
			} else if checkErr == nil {
				t.Fatal("accepted invalid object proof")
			}
			if v.cmd.ProcessState == nil {
				t.Fatal("Git reader was not reaped")
			}
		})
	}
}

func TestBlobVerifierCancellationUnblocksRead(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "git"), []byte("#!/bin/sh\nread -r first\nexec /bin/sleep 120\n"), 0755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir)
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	v, err := NewBlobVerifier(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if err := v.Ensure([]DurableBlob{{OID: strings.Repeat("a", 40)}}); err == nil {
		t.Fatal("accepted unanswered request")
	}
	if err := v.Close(); err == nil || v.cmd.ProcessState == nil || time.Since(start) > 5*time.Second {
		t.Fatalf("failed to reap canceled reader: %v, %v", v.cmd.ProcessState, err)
	}
}
