//go:build !darwin

package supervisor

import (
	"context"
	"errors"

	"github.com/KristjanPikhof/Auto-Commit-Daemon/internal/paths"
)

func RuntimeProcesses(context.Context, paths.Roots) ([]RuntimeProcess, error) {
	return nil, errors.New("session runtime discovery requires macOS")
}

func (RuntimeProcess) Retire(paths.Roots) error {
	return errors.New("session runtime handoff requires macOS")
}
