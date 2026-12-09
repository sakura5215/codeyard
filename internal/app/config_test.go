package app

import (
	"strings"
	"testing"
)

func TestMySQLDSN(t *testing.T) {
	t.Setenv("MYSQL_DSN", "")
	t.Setenv("MYSQL_HOST", "codeyard-mysql:3306")
	t.Setenv("MYSQL_USER", "root")
	t.Setenv("MYSQL_DATABASE", "codeyard")
	t.Setenv("MYSQL_PASSWORD", "mysql-abc123")

	want := "root:mysql-abc123@tcp(codeyard-mysql:3306)/codeyard?parseTime=true&charset=utf8mb4&loc=Local"
	if got := MySQLDSN(); got != want {
		t.Errorf("分开写时由程序拼出连接串\n实际 %s\n应为 %s", got, want)
	}

	// 完整的连接串优先。
	t.Setenv("MYSQL_DSN", "root:sakura@tcp(127.0.0.1:3307)/codeyard?parseTime=true&charset=utf8mb4&loc=Local")
	if got := MySQLDSN(); !strings.Contains(got, "127.0.0.1:3307") {
		t.Errorf("写了 MYSQL_DSN 时应原样使用，实际 %s", got)
	}

	// 没有密码时不写密码部分。
	t.Setenv("MYSQL_DSN", "")
	t.Setenv("MYSQL_PASSWORD", "")
	want = "root@tcp(codeyard-mysql:3306)/codeyard?parseTime=true&charset=utf8mb4&loc=Local"
	if got := MySQLDSN(); got != want {
		t.Errorf("没有密码时的连接串\n实际 %s\n应为 %s", got, want)
	}

	// 都没有配置：返回空串，由调用方报错。
	t.Setenv("MYSQL_HOST", "")
	if got := MySQLDSN(); got != "" {
		t.Errorf("没有配置时应返回空串，实际 %s", got)
	}
}
