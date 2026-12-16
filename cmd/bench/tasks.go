package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// task 是评测任务集里的一个任务（evals/tasks/<名字>/task.json，设计见 架构设计 2.11）。
type task struct {
	Name           string `json:"name"`
	Category       string `json:"category"`
	Instruction    string `json:"instruction"`
	MaxRuntimeSec  int    `json:"max_runtime_seconds"`
	Notes          string `json:"notes,omitempty"`
	EmptyWorkspace bool   `json:"empty_workspace,omitempty"`

	// Dir 是这个任务的目录，由加载时填上。
	Dir string `json:"-"`
}

// RepoPath 是夹具仓库（普通文件）的目录；VerifyPath 是断言文件的目录。
func (t task) RepoPath() string   { return filepath.Join(t.Dir, "repo") }
func (t task) VerifyPath() string { return filepath.Join(t.Dir, "verify") }

// loadTasks 读出任务集目录下的全部任务，按名字排序。filter 非空时只保留名字包含它的任务。
func loadTasks(root, filter string) ([]task, error) {
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil, fmt.Errorf("读取任务集目录 %s: %w", root, err)
	}
	var tasks []task
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(root, e.Name(), "task.json"))
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return nil, err
		}
		var t task
		if err := json.Unmarshal(raw, &t); err != nil {
			return nil, fmt.Errorf("解析 %s/task.json: %w", e.Name(), err)
		}
		if t.Name == "" {
			t.Name = e.Name()
		}
		if t.Name != e.Name() {
			return nil, fmt.Errorf("任务目录 %s 的 task.json 里名字是 %q，两者必须一致", e.Name(), t.Name)
		}
		t.Dir = filepath.Join(root, e.Name())
		if stat, err := os.Stat(filepath.Join(t.VerifyPath(), "verify.sh")); err != nil || stat.IsDir() {
			return nil, fmt.Errorf("任务 %s 缺少 verify/verify.sh", t.Name)
		}
		if !t.EmptyWorkspace {
			if stat, err := os.Stat(t.RepoPath()); err != nil || !stat.IsDir() {
				return nil, fmt.Errorf("任务 %s 缺少 repo/ 目录（或在 task.json 里设置 empty_workspace）", t.Name)
			}
		}
		if t.Instruction == "" {
			return nil, fmt.Errorf("任务 %s 的指令为空", t.Name)
		}
		if filter != "" && !strings.Contains(t.Name, filter) {
			continue
		}
		tasks = append(tasks, t)
	}
	sort.Slice(tasks, func(i, j int) bool { return tasks[i].Name < tasks[j].Name })
	return tasks, nil
}
