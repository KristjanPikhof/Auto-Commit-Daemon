package supervisor

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"unsafe"

	"github.com/KristjanPikhof/Auto-Commit-Daemon/internal/paths"
	"golang.org/x/sys/unix"
)

// Inspect only managed executable candidates. Kernel argv boundaries and XDG
// roots distinguish other installations, including ones sharing the binary.
func RuntimeProcesses(ctx context.Context, roots paths.Roots) ([]RuntimeProcess, error) {
	out, err := exec.CommandContext(ctx, "/bin/ps", "-ww", "-U", strconv.Itoa(os.Getuid()), "-o", "pid=,comm=").Output()
	if err != nil {
		return nil, err
	}
	var result []RuntimeProcess
	for line := range strings.SplitSeq(string(out), "\n") {
		line = strings.TrimSpace(line)
		id, path, _ := strings.Cut(line, " ")
		if strings.TrimSpace(path) != roots.ManagedBinaryPath() {
			continue
		}
		pid, err := strconv.Atoi(id)
		if err != nil {
			return nil, err
		}
		info, err := inspectManagedProcess(roots, pid)
		if err != nil {
			if errors.Is(err, unix.ESRCH) || errors.Is(unix.Kill(pid, 0), unix.ESRCH) {
				continue
			}
			return nil, fmt.Errorf("identify managed process %d: %w", pid, err)
		}
		if info.PID != 0 {
			result = append(result, info)
		}
	}
	return result, nil
}

func inspectManagedProcess(roots paths.Roots, pid int) (RuntimeProcess, error) {
	var zero RuntimeProcess
	info, err := unix.SysctlKinfoProc("kern.proc.pid", pid)
	if err != nil {
		return zero, err
	}
	if info.Eproc.Ucred.Uid != uint32(os.Getuid()) || info.Proc.P_pid != int32(pid) {
		return zero, nil
	}
	raw, err := unix.SysctlRaw("kern.procargs2", pid)
	if err != nil {
		return zero, err
	}
	if len(raw) < 5 {
		return zero, errors.New("incomplete kernel process arguments")
	}
	argc := int(binary.NativeEndian.Uint32(raw[:4]))
	exe, tail, ok := bytes.Cut(raw[4:], []byte{0})
	if !ok || string(exe) != roots.ManagedBinaryPath() {
		return zero, nil
	}
	fields := strings.Split(string(bytes.TrimLeft(tail, "\x00")), "\x00")
	if argc < 1 || argc > len(fields) {
		return zero, errors.New("incomplete kernel argv")
	}
	args, env := fields[:argc], fields[argc:]
	if args[0] != roots.ManagedBinaryPath() {
		return zero, nil
	}
	if !slices.Contains(env, "XDG_STATE_HOME="+filepath.Dir(roots.State)) ||
		!slices.Contains(env, "XDG_CONFIG_HOME="+filepath.Dir(roots.Config)) ||
		!slices.Contains(env, "XDG_DATA_HOME="+filepath.Dir(roots.Share)) {
		return zero, nil
	}
	version, err := processIDVersion(pid)
	if err != nil {
		return zero, err
	}
	proc := RuntimeProcess{PID: pid, Parent: int(info.Eproc.Ppid), Start: info.Proc.P_starttime.Nano(), IDVersion: version}
	if slices.Equal(args[1:], []string{"internal", "supervisor", "run"}) {
		return proc, nil
	}
	if len(args) == 14 && args[12] == "--publication-hold" && args[13] == roots.SetupPublicationHoldPath() {
		args = args[:12]
	}
	if len(args) != 12 || !slices.Equal(args[1:5], []string{"internal", "worker", "supervise", "--repository-id"}) ||
		!validRepositoryID(args[5]) || !slices.Equal(args[6:], []string{"--state-root", roots.State, "--share-root", roots.Share, "--config-root", roots.Config}) {
		return zero, nil
	}
	proc.RepositoryID = args[5]
	return proc, nil
}

func (p RuntimeProcess) Retire(roots paths.Roots) error {
	current, err := inspectManagedProcess(roots, p.PID)
	if err != nil {
		return err
	}
	if p != current {
		return fmt.Errorf("process %d changed identity during runtime handoff", p.PID)
	}
	// The kernel checks the PID generation alongside the signal, closing the
	// reuse window after the final identity check. Never fall back to kill(2).
	token := [8]uint32{5: uint32(p.PID), 7: p.IDVersion}
	_, _, errno := unix.Syscall6(unix.SYS_PROC_INFO, procSignalAuditToken, 0, uintptr(unix.SIGTERM), 0, uintptr(unsafe.Pointer(&token)), unsafe.Sizeof(token))
	if errno != 0 {
		return errno
	}
	return nil
}

// Darwin libproc's proc_pidinfo and proc_signal_with_audittoken share the
// proc_info syscall. Keep the release build independent of cgo.
// The ABI is defined in XNU bsd/sys/proc_info_private.h.
const (
	procCallPIDInfo             = 2
	procPIDUniqueIdentifierInfo = 17
	procSignalAuditToken        = 0x11
)

func processIDVersion(pid int) (uint32, error) {
	var info struct {
		UUID                             [16]byte
		UniqueID, ParentUniqueID         uint64
		IDVersion, OriginalParentVersion uint32
		Reserved                         [2]uint64
	}
	n, _, errno := unix.Syscall6(unix.SYS_PROC_INFO, procCallPIDInfo, uintptr(pid), procPIDUniqueIdentifierInfo, 0, uintptr(unsafe.Pointer(&info)), unsafe.Sizeof(info))
	if errno != 0 {
		return 0, errno
	}
	if n != unsafe.Sizeof(info) || info.IDVersion == 0 {
		return 0, errors.New("missing kernel process generation")
	}
	return info.IDVersion, nil
}
