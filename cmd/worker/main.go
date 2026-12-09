// 命令 worker 启动执行进程：领取任务、运行 harness、上报进度与用量。
package main

import (
	"log"

	"github.com/sakura5215/codeyard/internal/app"
)

func main() {
	ctx, cancel := app.RunSignal()
	defer cancel()
	if err := app.Worker(ctx); err != nil {
		log.Fatal(err)
	}
}
