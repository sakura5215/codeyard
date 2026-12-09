// 命令 gateway 启动接入层：受理任务、查询任务、推送进度。
package main

import (
	"log"

	"github.com/sakura5215/codeyard/internal/app"
)

func main() {
	ctx, cancel := app.RunSignal()
	defer cancel()
	if err := app.Gateway(ctx); err != nil {
		log.Fatal(err)
	}
}
