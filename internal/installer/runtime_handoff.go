package installer

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/KristjanPikhof/Auto-Commit-Daemon/internal/central"
	"github.com/KristjanPikhof/Auto-Commit-Daemon/internal/daemon"
	"github.com/KristjanPikhof/Auto-Commit-Daemon/internal/paths"
	"github.com/KristjanPikhof/Auto-Commit-Daemon/internal/supervisor"
)

// Called with session startup fenced, before replacing any installed file.
func stopRuntimeForUpgrade(ctx context.Context, roots paths.Roots, registry *central.Registry, status supervisor.Status) error {
	processes, err := supervisor.RuntimeProcesses(ctx, roots)
	if err != nil {
		return err
	}
	parents := make(map[int]supervisor.RuntimeProcess)
	for _, p := range processes {
		if p.RepositoryID == "" {
			parents[p.PID] = p
		}
	}
	if _, ok := parents[status.PID]; !ok && status.PID != 0 {
		return errors.New("cannot identify the supervisor answering the runtime socket")
	}
	records := make(map[string][]central.RepoRecord)
	for _, r := range registry.Repos {
		if !r.LifecycleDisabled() {
			records[r.RepositoryID] = append(records[r.RepositoryID], r)
		}
	}
	for _, p := range processes {
		if p.RepositoryID == "" {
			continue
		}
		if _, ok := parents[p.Parent]; !ok || len(records[p.RepositoryID]) == 0 {
			return fmt.Errorf("cannot prove ownership of repository worker %d", p.PID)
		}
	}
	if len(parents) == 1 && status.PID != 0 {
		if err := shutdownSupervisor(ctx, roots); err != nil {
			return err
		}
	} else {
		// Old supervisors can kill their children on shutdown. Drain the actual
		// writer directly, then hold its lock so no waiting wrapper can take over.
		for id, group := range records {
			reply, err := supervisor.DoWorker(ctx, supervisor.WorkerSocketPath(roots, id), supervisor.Request{
				ID: "handoff-owner", Method: "status", RepositoryID: id,
			}, time.Second)
			if err != nil || !reply.OK {
				return fmt.Errorf("cannot identify active worker for %s: %v", id, err)
			}
			owner, err := decode[supervisor.WorkerReadiness](reply.Data)
			if err != nil || !owner.Ready || owner.RepositoryID != id {
				return fmt.Errorf("invalid worker identity for %s", id)
			}
			var target supervisor.RuntimeProcess
			for _, p := range processes {
				if p.RepositoryID == id && p.PID == owner.PID {
					target = p
					break
				}
			}
			if target.PID == 0 {
				return fmt.Errorf("worker for %s changed during handoff", id)
			}
			for _, r := range group {
				reply, err := supervisor.DoWorker(ctx, supervisor.WorkerSocketPath(roots, id), supervisor.Request{
					ID: "handoff-checkpoint", Method: "checkpoint_barrier", RepositoryID: id, WorktreeID: r.WorktreeID,
					DeadlineMS: time.Now().Add(supervisor.CheckpointBarrierTimeout).UnixMilli(),
				}, supervisor.CheckpointBarrierTimeout)
				if err != nil || !reply.OK {
					return fmt.Errorf("checkpoint %s before handoff: %v %v", r.Path, err, reply.Error)
				}
			}
			if err := target.Retire(roots); err != nil {
				return err
			}
			if err := waitProcessGone(ctx, target.PID); err != nil {
				return err
			}
			lock, err := daemon.AcquireDaemonLock(group[0].CommonDir)
			if err != nil {
				return err
			}
			defer lock.Release()
		}
		for _, p := range parents {
			if err := p.Retire(roots); err != nil {
				return err
			}
		}
	}
	for _, p := range processes {
		if err := waitProcessGone(ctx, p.PID); err != nil {
			return err
		}
	}
	left, err := supervisor.RuntimeProcesses(ctx, roots)
	if err != nil {
		return err
	}
	if len(left) != 0 {
		return errors.New("managed runtime processes remain after shutdown")
	}
	if len(parents) == 1 && status.PID != 0 {
		for _, group := range records {
			lock, err := daemon.AcquireDaemonLock(group[0].CommonDir)
			if err != nil {
				return err
			}
			defer lock.Release()
		}
	}
	return nil
}

func waitProcessGone(ctx context.Context, pid int) error {
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for processAlive(pid) {
		select {
		case <-ctx.Done():
			return fmt.Errorf("wait for process %d: %w", pid, ctx.Err())
		case <-ticker.C:
		}
	}
	return nil
}
