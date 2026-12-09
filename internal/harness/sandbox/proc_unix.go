//go:build !windows

package sandbox

import (
	"errors"
	"fmt"
	"syscall"
)

// newProcessGroup 让命令运行在独立的进程组里。
func newProcessGroup() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{Setpgid: true}
}

// killProcessGroup 终止整个进程组，连同命令启动的子进程。
func killProcessGroup(pid int) error {
	if err := syscall.Kill(-pid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
		return fmt.Errorf("sandbox: 终止进程组: %w", err)
	}
	return nil
}
