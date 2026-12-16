package main

import (
	"fmt"
	"os/exec"
	"strings"
)

// runCmdIn 在 dir 里运行一条命令，错误信息带合并后的输出。
func runCmdIn(dir string, name string, args ...string) error {
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		msg := strings.TrimSpace(string(out))
		if msg == "" {
			msg = err.Error()
		}
		return fmt.Errorf("%s %s 失败: %s", name, strings.Join(args, " "), msg)
	}
	return nil
}
