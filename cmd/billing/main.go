// 命令 billing 启动计费进程：用量入账、对账。
package main

import (
	"log"

	"github.com/sakura5215/codeyard/internal/app"
)

func main() {
	ctx, cancel := app.RunSignal()
	defer cancel()
	if err := app.Billing(ctx); err != nil {
		log.Fatal(err)
	}
}
