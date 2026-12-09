// 命令 autoscaler 启动自动扩缩进程：按需要处理的任务量调整执行器的数量。
package main

import (
	"log"

	"github.com/sakura5215/codeyard/internal/app"
)

func main() {
	ctx, cancel := app.RunSignal()
	defer cancel()
	if err := app.Autoscaler(ctx); err != nil {
		log.Fatal(err)
	}
}
