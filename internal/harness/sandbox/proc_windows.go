//go:build windows

package sandbox

import (
	"fmt"
	"os/exec"
	"strconv"
	"syscall"
)

// newProcessGroup 让命令运行在独立的进程组里。
func newProcessGroup() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{CreationFlags: syscall.CREATE_NEW_PROCESS_GROUP}
}

// killProcessGroup 强制结束整棵进程树，连同命令启动的子进程。
func killProcessGroup(pid int) error {
	kill := exec.Command("taskkill", "/T", "/F", "/PID", strconv.Itoa(pid))
	if err := kill.Run(); err != nil {
		return fmt.Errorf("sandbox: 结束进程树: %w", err)
	}
	return nil
}
