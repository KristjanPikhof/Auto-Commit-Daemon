package git

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"time"
)

// BlobVerifier runs one Git reader for a durable scan. The caller supplies
// bounded chunks on one goroutine and closes the reader before claiming coverage.
type BlobVerifier struct {
	ctx    context.Context
	repo   string
	cmd    *exec.Cmd
	cancel context.CancelFunc
	in     io.WriteCloser
	out    *bufio.Reader
	stderr bytes.Buffer
}

// NewBlobVerifier starts a reader tied to the scan context.
func NewBlobVerifier(ctx context.Context, repo string) (*BlobVerifier, error) {
	ctx, cancel := context.WithCancel(ctx)
	cmd := exec.CommandContext(ctx, "git", "cat-file", "--batch-check=%(objectname) %(objecttype)")
	cmd.Dir = repo
	cmd.Env = scrubEnv(nil)
	in, err := cmd.StdinPipe()
	if err != nil {
		cancel()
		return nil, err
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		cancel()
		_ = in.Close()
		return nil, err
	}
	// Closing our pipe ends also unblocks a caller when a wrapper around Git
	// has a descendant holding the other end.
	cmd.Cancel = func() error {
		_ = in.Close()
		_ = out.Close()
		return cmd.Process.Kill()
	}
	v := &BlobVerifier{ctx: ctx, repo: repo, cmd: cmd, cancel: cancel, in: in, out: bufio.NewReader(out)}
	cmd.Stderr = &v.stderr
	cmd.WaitDelay = time.Second
	if err := cmd.Start(); err != nil {
		cancel()
		_ = in.Close()
		_ = out.Close()
		return nil, err
	}
	return v, nil
}

// Ensure checks the exact object IDs and types. Only missing objects incur
// a durable write and its independent post-write verification.
func (v *BlobVerifier) Ensure(blobs []DurableBlob) error {
	seen := make(map[string]bool, len(blobs))
	unique := make([]DurableBlob, 0, len(blobs))
	var input bytes.Buffer
	for _, blob := range blobs {
		if !exactObjectID(blob.OID) {
			return errors.New("git: invalid blob object ID")
		}
		if !seen[blob.OID] {
			seen[blob.OID] = true
			unique = append(unique, blob)
			input.WriteString(blob.OID)
			input.WriteByte('\n')
		}
	}
	if len(unique) == 0 {
		return nil
	}
	missing, err := v.check(&input, unique)
	if err != nil {
		return fmt.Errorf("git: verify durable blob batch: %w", err)
	}
	for _, blob := range missing {
		written, err := HashObjectStdinDurable(v.ctx, v.repo, blob.Content)
		if err != nil {
			return err
		}
		if written != blob.OID {
			return fmt.Errorf("git: durable blob wrote %s, want %s", written, blob.OID)
		}
	}
	return nil
}

func (v *BlobVerifier) check(input *bytes.Buffer, blobs []DurableBlob) (missing []DurableBlob, err error) {
	readCtx, cancel := context.WithTimeout(v.ctx, DefaultReadTimeout)
	defer cancel()
	stop := context.AfterFunc(readCtx, v.cancel)
	defer stop()
	// Git can fill stdout before it has consumed the whole input chunk.
	wrote := make(chan error, 1)
	go func() {
		_, e := input.WriteTo(v.in)
		if e != nil {
			v.cancel()
		}
		wrote <- e
	}()
	defer func() {
		if err != nil {
			v.cancel()
		}
		err = errors.Join(err, <-wrote, readCtx.Err())
	}()
	for _, blob := range blobs {
		line, e := v.out.ReadSlice('\n')
		if e != nil {
			return nil, e
		}
		oid, kind, ok := strings.Cut(strings.TrimSuffix(string(line), "\n"), " ")
		if !ok || oid != blob.OID {
			return nil, errors.New("git: malformed durable blob batch response")
		}
		switch kind {
		case "blob":
		case "missing":
			missing = append(missing, blob)
		default:
			return nil, fmt.Errorf("git: durable object %s has type %s, want blob", oid, kind)
		}
	}
	return missing, nil
}

// Close requires EOF and a successful exit. A truncated, extra, or failed
// response must never let a checkpoint claim that its objects are durable.
func (v *BlobVerifier) Close() error {
	defer v.cancel()
	timer := time.AfterFunc(DefaultReadTimeout, v.cancel)
	defer timer.Stop()
	_ = v.in.Close()
	_, err := v.out.ReadByte()
	if err == nil {
		err = errors.New("git: durable blob batch returned extra rows")
	}
	if errors.Is(err, io.EOF) {
		err = nil
	} else {
		v.cancel()
	}
	waitErr := v.cmd.Wait()
	if detail := strings.TrimSpace(v.stderr.String()); waitErr != nil && detail != "" {
		waitErr = fmt.Errorf("git cat-file: %w: %s", waitErr, detail)
	}
	return errors.Join(err, waitErr, v.ctx.Err())
}
