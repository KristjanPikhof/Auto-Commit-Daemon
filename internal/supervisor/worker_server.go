package supervisor

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/KristjanPikhof/Auto-Commit-Daemon/internal/paths"
)

func WorkerSocketPath(roots interface{ SupervisorSocketPath() string }, repositoryID string) string {
	if !validRepositoryID(repositoryID) {
		return ""
	}
	return filepath.Join(filepath.Dir(roots.SupervisorSocketPath()), "worker-"+repositoryID+".sock")
}

type WorkerReadiness struct {
	RepositoryID string `json:"repository_id"`
	PID          int    `json:"pid"`
	Ready        bool   `json:"ready"`
}

// ProbeWorker verifies the responding owner without opening a worktree database.
func ProbeWorker(ctx context.Context, roots paths.Roots, repositoryID string, pid int) (ready, responsive bool) {
	if pid <= 0 {
		return false, false
	}
	reply, err := DoWorker(ctx, WorkerSocketPath(roots, repositoryID), Request{Version: ProtocolVersion, ID: "worker-readiness", Method: "status", RepositoryID: repositoryID}, time.Second)
	if err != nil || !reply.OK || reply.Error != nil {
		return false, false
	}
	data, err := json.Marshal(reply.Data)
	var owner WorkerReadiness
	if err != nil || json.Unmarshal(data, &owner) != nil || owner.PID != pid || owner.RepositoryID != repositoryID {
		return false, false
	}
	return owner.Ready, true
}

type WorkerHandler interface {
	HandleWorkerRequest(context.Context, Request) (any, *ProtocolError)
}

type workerProgressKey struct{}

// ReportWorkerProgress sends an optional update on the caller's connection.
func ReportWorkerProgress(ctx context.Context, value any) {
	if report, ok := ctx.Value(workerProgressKey{}).(func(any)); ok {
		report(value)
	}
}

func ServeWorker(ctx context.Context, socketPath string, handler WorkerHandler) error {
	if handler == nil {
		return errors.New("supervisor: nil worker handler")
	}
	if err := os.MkdirAll(filepath.Dir(socketPath), 0o700); err != nil {
		return err
	}
	if err := removeStaleSocket(socketPath); err != nil {
		return err
	}
	listener, err := net.Listen("unix", socketPath)
	if err != nil {
		return err
	}
	defer listener.Close()
	if err := os.Chmod(socketPath, 0o600); err != nil {
		return err
	}
	serveCtx, cancel := context.WithCancel(ctx)
	var clients sync.WaitGroup
	defer func() { cancel(); clients.Wait() }()
	go func() { <-serveCtx.Done(); _ = listener.Close() }()
	for {
		conn, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		clients.Add(1)
		go func() {
			defer clients.Done()
			stop := context.AfterFunc(serveCtx, func() { _ = conn.Close() })
			defer stop()
			serveWorkerConnection(serveCtx, conn, handler)
		}()
	}
}

func serveWorkerConnection(parent context.Context, conn net.Conn, handler WorkerHandler) {
	defer conn.Close()
	var request Request
	if err := json.NewDecoder(bufio.NewReader(io.LimitReader(conn, 1<<20))).Decode(&request); err != nil {
		_ = json.NewEncoder(conn).Encode(Response{Version: ProtocolVersion, Error: &ProtocolError{Code: "invalid_request", Message: "invalid JSON request"}})
		return
	}
	response := Response{Version: ProtocolVersion, ID: request.ID}
	if err := request.Validate(); err != nil {
		response.Error = &ProtocolError{Code: "invalid_request", Message: err.Error()}
		_ = json.NewEncoder(conn).Encode(response)
		return
	}
	ctx := parent
	var cancel context.CancelFunc
	if request.DeadlineMS > 0 {
		ctx, cancel = context.WithDeadline(parent, time.UnixMilli(request.DeadlineMS))
	} else {
		ctx, cancel = context.WithTimeout(parent, 30*time.Second)
	}
	defer cancel()
	encoder := json.NewEncoder(conn)
	if request.Method == "finish_start" && request.ReportProgress {
		disconnected := false
		ctx = context.WithValue(ctx, workerProgressKey{}, func(value any) {
			if disconnected {
				return
			}
			raw, err := json.Marshal(value)
			if err != nil {
				return
			}
			// A client that stops reading must not stall checkpoint work.
			_ = conn.SetWriteDeadline(time.Now().Add(time.Second))
			disconnected = encoder.Encode(Response{Version: ProtocolVersion, ID: request.ID, Progress: raw}) != nil
			_ = conn.SetWriteDeadline(time.Time{})
		})
	}
	response.Data, response.Error = handler.HandleWorkerRequest(ctx, request)
	response.OK = response.Error == nil
	_ = encoder.Encode(response)
}

func DoWorker(ctx context.Context, socketPath string, request Request, timeout time.Duration) (Response, error) {
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	client := Client{SocketPath: socketPath, Timeout: timeout}
	response, err := client.Do(ctx, request)
	if err != nil {
		return Response{}, fmt.Errorf("worker unavailable: %w", err)
	}
	return response, nil
}
