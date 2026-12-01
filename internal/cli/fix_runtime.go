package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/KristjanPikhof/Auto-Commit-Daemon/internal/central"
	"github.com/KristjanPikhof/Auto-Commit-Daemon/internal/paths"
	"github.com/KristjanPikhof/Auto-Commit-Daemon/internal/supervisor"
)

func withQuiescedRepositoryRuntime(
	ctx context.Context,
	roots paths.Roots,
	repositoryID string,
	operation func(context.Context) error,
) error {
	return withQuiescedRepositoryRuntimeForCommand(ctx, roots, repositoryID, "acd fix", operation)
}

func withQuiescedRepositoryRuntimeForCommand(
	ctx context.Context,
	roots paths.Roots,
	repositoryID string,
	command string,
	operation func(context.Context) error,
) error {
	if operation == nil {
		return fmt.Errorf("%s: nil repository maintenance operation", command)
	}
	registry, err := central.Load(roots)
	if err != nil {
		return fmt.Errorf("%s: load registry for runtime maintenance\nDetails: %w", command, err)
	}
	enabled := make([]central.RepoRecord, 0)
	for _, record := range registry.Repos {
		if record.RepositoryID == repositoryID && !record.LifecycleDisabled() {
			enabled = append(enabled, record)
		}
	}
	client := supervisor.Client{SocketPath: roots.SupervisorSocketPath(), Timeout: supervisor.CheckpointBarrierTimeout}
	checkpointCtx, cancelCheckpoints := context.WithTimeout(ctx, 30*time.Second)
	defer cancelCheckpoints()
	for _, record := range enabled {
		if err := checkpointWorktreeBeforeMaintenance(checkpointCtx, client, repositoryID, record.WorktreeID); err != nil {
			return fmt.Errorf("%s: protect worktree %s before maintenance\nDetails: %w", command, record.Path, err)
		}
	}

	beginResponse, err := client.Do(ctx, supervisor.Request{
		Version: supervisor.ProtocolVersion, ID: fmt.Sprintf("fix-maintenance-begin-%d", time.Now().UnixNano()),
		Method: "maintenance_begin", RepositoryID: repositoryID,
		DeadlineMS: time.Now().Add(30 * time.Second).UnixMilli(),
	})
	if err != nil {
		return fmt.Errorf("%s: stop shared repository worker\nDetails: %w", command, err)
	}
	if beginResponse.Error != nil {
		return fmt.Errorf("%s: stop shared repository worker: %s", command, beginResponse.Error.Message)
	}
	lease, err := decodeProductData[supervisor.MaintenanceLease](beginResponse.Data)
	if err != nil {
		return fmt.Errorf("%s: decode repository maintenance lease: %w", command, err)
	}
	if lease.Token == "" {
		return fmt.Errorf("%s: repository maintenance lease has no token", command)
	}

	operationCtx, cancelOperation := context.WithCancel(ctx)
	renewDone := make(chan error, 1)
	go renewRepositoryMaintenance(operationCtx, client, repositoryID, lease.Token, command, cancelOperation, renewDone)
	operationErr := operation(operationCtx)
	cancelOperation()
	renewErr := <-renewDone

	endCtx, endCancel := context.WithTimeout(context.Background(), 30*time.Second)
	params, _ := json.Marshal(map[string]string{"token": lease.Token})
	endResponse, endErr := client.Do(endCtx, supervisor.Request{
		Version: supervisor.ProtocolVersion, ID: fmt.Sprintf("fix-maintenance-end-%d", time.Now().UnixNano()),
		Method: "maintenance_end", RepositoryID: repositoryID, Params: params,
		DeadlineMS: time.Now().Add(30 * time.Second).UnixMilli(),
	})
	if endErr == nil && endResponse.Error != nil {
		endErr = errors.New(endResponse.Error.Message)
	}
	if endErr == nil && len(enabled) > 0 {
		endErr = waitControlWorkerReady(endCtx, controlRepoLookup{Roots: roots, Record: enabled[0]}, 30*time.Second, io.Discard)
	}
	endCancel()
	if endErr != nil {
		endErr = fmt.Errorf("%s: restore shared repository worker\nDetails: %w", command, endErr)
	}
	return errors.Join(operationErr, renewErr, endErr)
}

func checkpointWorktreeBeforeMaintenance(
	ctx context.Context,
	client supervisor.Client,
	repositoryID, worktreeID string,
) error {
	var lastErr error
	for {
		request := supervisor.Request{
			Version: supervisor.ProtocolVersion,
			ID:      fmt.Sprintf("maintenance-checkpoint-%s-%d", worktreeID, time.Now().UnixNano()),
			Method:  "checkpoint_barrier", RepositoryID: repositoryID, WorktreeID: worktreeID,
			DeadlineMS: time.Now().Add(supervisor.CheckpointBarrierTimeout).UnixMilli(),
		}
		response, err := client.Do(ctx, request)
		if err == nil && response.Error == nil {
			return nil
		}
		if err != nil {
			lastErr = err
		} else {
			lastErr = errors.New(response.Error.Message)
			if !response.Error.Retryable {
				return lastErr
			}
		}
		timer := time.NewTimer(250 * time.Millisecond)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return errors.Join(lastErr, ctx.Err())
		case <-timer.C:
		}
	}
}

func renewRepositoryMaintenance(
	ctx context.Context,
	client supervisor.Client,
	repositoryID, token, command string,
	cancel context.CancelFunc,
	done chan<- error,
) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	params, _ := json.Marshal(map[string]string{"token": token})
	for {
		select {
		case <-ctx.Done():
			done <- nil
			return
		case <-ticker.C:
			response, err := client.Do(ctx, supervisor.Request{
				Version: supervisor.ProtocolVersion, ID: fmt.Sprintf("fix-maintenance-renew-%d", time.Now().UnixNano()),
				Method: "maintenance_renew", RepositoryID: repositoryID, Params: params,
				DeadlineMS: time.Now().Add(10 * time.Second).UnixMilli(),
			})
			if err == nil && response.Error != nil {
				err = errors.New(response.Error.Message)
			}
			if err != nil {
				if ctx.Err() != nil {
					done <- nil
					return
				}
				cancel()
				done <- fmt.Errorf("%s: renew repository maintenance lease: %w", command, err)
				return
			}
		}
	}
}
