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
	var orphans []supervisor.RuntimeProcess
	for _, p := range processes {
		if p.RepositoryID == "" {
			continue
		}
		if len(records[p.RepositoryID]) == 0 {
			return fmt.Errorf("unregistered managed worker %d", p.PID)
		}
		if _, ok := parents[p.Parent]; !ok {
			if p.Parent != 1 {
				return fmt.Errorf("cannot identify parent of managed worker %d", p.PID)
			}
			orphans = append(orphans, p)
		}
	}
	cooperative := len(parents) == 1 && len(orphans) == 0 && status.PID != 0
	if cooperative {
		if err := shutdownSupervisor(ctx, roots); err != nil {
			return err
		}
	} else {
		// Old supervisors can kill their children on shutdown. Drain the actual
		// writer directly, then hold its lock so no waiting wrapper can take over.
		for id, group := range records {
			lock, err := drainRepositoryOwner(ctx, roots, id, group, processes)
			if err != nil {
				return err
			}
			defer lock.Release()
		}
		for _, p := range orphans {
			if processAlive(p.PID) {
				if err := p.Retire(roots); err != nil {
					return err
				}
			}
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
	if cooperative {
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

func drainRepositoryOwner(ctx context.Context, roots paths.Roots, id string, group []central.RepoRecord, processes []supervisor.RuntimeProcess) (*daemon.DaemonLock, error) {
	socket := supervisor.WorkerSocketPath(roots, id)
	reply, err := supervisor.DoWorker(ctx, socket, supervisor.Request{ID: "handoff-owner", Method: "status", RepositoryID: id}, time.Second)
	if err != nil || !reply.OK {
		// A registered worktree can be awaiting startup. Hold the lock and
		// prove its saved state before treating the missing socket as idle.
		lock, lockErr := daemon.AcquireDaemonLock(group[0].CommonDir)
		if lockErr != nil {
			return nil, fmt.Errorf("cannot identify active worker for %s: %w", id, lockErr)
		}
		for _, r := range group {
			if err := proveRuntimeUpgradeGitDurable(ctx, r); err != nil {
				lock.Release()
				return nil, err
			}
		}
		return lock, nil
	}
	owner, err := decode[supervisor.WorkerReadiness](reply.Data)
	if err != nil || !owner.Ready || owner.RepositoryID != id {
		return nil, fmt.Errorf("invalid worker identity for %s", id)
	}
	for _, target := range processes {
		if target.RepositoryID != id || target.PID != owner.PID {
			continue
		}
		for _, r := range group {
			reply, err := supervisor.DoWorker(ctx, socket, supervisor.Request{
				ID: "handoff-checkpoint", Method: "checkpoint_barrier", RepositoryID: id, WorktreeID: r.WorktreeID,
				DeadlineMS: time.Now().Add(supervisor.CheckpointBarrierTimeout).UnixMilli(),
			}, supervisor.CheckpointBarrierTimeout)
			if err != nil || !reply.OK {
				return nil, fmt.Errorf("checkpoint %s before handoff: %v %v", r.Path, err, reply.Error)
			}
		}
		if err := target.Retire(roots); err != nil {
			return nil, err
		}
		if err := waitProcessGone(ctx, target.PID); err != nil {
			return nil, err
		}
		return daemon.AcquireDaemonLock(group[0].CommonDir)
	}
	return nil, fmt.Errorf("worker for %s changed during handoff", id)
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
