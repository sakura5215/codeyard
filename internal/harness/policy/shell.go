package policy

import (
	"fmt"
	"path/filepath"
	"strings"
)

// 本文件把一条 shell 命令拆成结构，并逐项检查。

// simpleCommand 是一条不含管道和连接符的子命令。
type simpleCommand struct {
	// words 是去掉引号后的程序和参数。
	words []string
	// redirects 是这条子命令里的重定向。
	redirects []redirect
}

type redirect struct {
	// op 是重定向符号，例如 ">"、">>"、">&"。
	op string
	// target 是重定向目标：文件路径，或者文件描述符编号。
	target string
}

// pipeline 是一条管道：用竖线连接的一串子命令。
type pipeline []simpleCommand

type tokenKind int

const (
	tokenWord tokenKind = iota
	tokenOp
)

type token struct {
	kind tokenKind
	text string
	// spacedBefore 表示符号前面有空格，用来区分 "2> 文件" 和 "echo 2 > 文件"。
	spacedBefore bool
}

// 多字符的符号要排在单字符之前匹配。
var operators = []string{
	"&>>", "&>", ">>", "<<-", "<<", ">&", "<&", ">|", "<>",
	"&&", "||", ";;", "|", "&", ";", ">", "<", "(", ")",
}

func structureErr(format string, args ...any) error {
	return fmt.Errorf("policy: "+format, args...)
}

// parseShell 把命令拆成若干条管道。
//
// 遇到看不清内容的写法时返回错误，审批链据此拒绝。
func parseShell(cmd string) ([]pipeline, error) {
	tokens, err := tokenize(cmd)
	if err != nil {
		return nil, err
	}
	var pipelines []pipeline
	var current pipeline
	c := simpleCommand{}

	endCommand := func() {
		if len(c.words) > 0 || len(c.redirects) > 0 {
			current = append(current, c)
		}
		c = simpleCommand{}
	}
	endPipeline := func() {
		endCommand()
		if len(current) > 0 {
			pipelines = append(pipelines, current)
		}
		current = nil
	}

	for i := 0; i < len(tokens); i++ {
		t := tokens[i]
		if t.kind == tokenWord {
			c.words = append(c.words, t.text)
			continue
		}
		if isRedirectOp(t.text) {
			// "2> 文件" 这种写法里，紧挨着符号的数字是文件描述符，不是参数。
			if !t.spacedBefore && len(c.words) > 0 && isDigits(c.words[len(c.words)-1]) {
				c.words = c.words[:len(c.words)-1]
			}
			if i+1 >= len(tokens) || tokens[i+1].kind != tokenWord {
				return nil, structureErr("重定向符号 %s 后面缺少目标", t.text)
			}
			c.redirects = append(c.redirects, redirect{op: t.text, target: tokens[i+1].text})
			i++
			continue
		}
		switch t.text {
		case "|":
			endCommand()
		case ";", "&&", "||", "&", ";;":
			endPipeline()
		default:
			return nil, structureErr("命令里有括号分组或子 shell，无法逐条检查；请拆成多步")
		}
	}
	endPipeline()
	return pipelines, nil
}

func isRedirectOp(op string) bool {
	switch op {
	case ">", ">>", ">|", "<", "<<", "<<-", "<>", ">&", "<&", "&>", "&>>":
		return true
	}
	return false
}

func isDigits(s string) bool {
	if s == "" {
		return false
	}
	for _, ch := range s {
		if ch < '0' || ch > '9' {
			return false
		}
	}
	return true
}

func isSpace(ch byte) bool {
	return ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r'
}

// tokenize 把命令切成一个个词和符号：去掉引号，记录每个符号前面是否有空格。
//
// 下面这些写法会让后面的内容无法逐条看清，遇到就报错：
// 命令替换 $(...) 和反引号、进程替换 <(...)、没有闭合的引号。
func tokenize(s string) ([]token, error) {
	var tokens []token
	var word strings.Builder
	hasWord := false
	flush := func() {
		if hasWord {
			tokens = append(tokens, token{kind: tokenWord, text: word.String()})
			word.Reset()
			hasWord = false
		}
	}

	for i := 0; i < len(s); {
		start := i
		ch := s[i]
		switch {
		case ch == ' ' || ch == '\t' || ch == '\r':
			flush()
			i++
		case ch == '\n':
			flush()
			tokens = append(tokens, token{kind: tokenOp, text: ";", spacedBefore: true})
			i++
		case ch == '#' && !hasWord:
			// 注释一直到行尾。
			for i < len(s) && s[i] != '\n' {
				i++
			}
		case ch == '\\' && i+1 < len(s):
			word.WriteByte(s[i+1])
			hasWord = true
			i += 2
		case ch == '\'':
			end := strings.IndexByte(s[i+1:], '\'')
			if end < 0 {
				return nil, structureErr("单引号没有闭合")
			}
			word.WriteString(s[i+1 : i+1+end])
			hasWord = true
			i += end + 2
		case ch == '"':
			j := i + 1
			for j < len(s) && s[j] != '"' {
				if s[j] == '\\' && j+1 < len(s) {
					j += 2
					continue
				}
				if s[j] == '`' {
					return nil, structureErr("双引号里有反引号命令替换，无法提前看清内容；请拆成多步")
				}
				if s[j] == '$' && j+1 < len(s) && s[j+1] == '(' && !(j+2 < len(s) && s[j+2] == '(') {
					return nil, structureErr("双引号里有 $(...) 命令替换，无法提前看清内容；请先把结果存进变量再使用")
				}
				j++
			}
			if j >= len(s) {
				return nil, structureErr("双引号没有闭合")
			}
			word.WriteString(unescapeDouble(s[i+1 : j]))
			hasWord = true
			i = j + 1
		case ch == '$' && i+2 < len(s) && s[i+1] == '(' && s[i+2] == '(':
			// 算术展开 $((...)) 里只有算式，没有命令，整体当作一个词。
			end := strings.Index(s[i:], "))")
			if end < 0 {
				return nil, structureErr("算术展开 $((...)) 没有闭合")
			}
			word.WriteString(s[i : i+end+2])
			hasWord = true
			i += end + 2
		case ch == '$' && i+1 < len(s) && s[i+1] == '(':
			return nil, structureErr("命令里有 $(...) 命令替换，无法提前看清内容；请拆成多步，或先把结果存进变量")
		case ch == '`':
			return nil, structureErr("命令里有反引号命令替换，无法提前看清内容；请拆成多步")
		case ch == '<' && i+1 < len(s) && s[i+1] == '(':
			return nil, structureErr("命令里有 <(...) 进程替换，无法提前看清内容；请拆成多步")
		default:
			if op := matchOperator(s[i:]); op != "" {
				flush()
				tokens = append(tokens, token{kind: tokenOp, text: op, spacedBefore: start == 0 || isSpace(s[start-1])})
				i += len(op)
			} else {
				word.WriteByte(ch)
				hasWord = true
				i++
			}
		}
	}
	flush()
	return tokens, nil
}

// unescapeDouble 处理双引号里的转义：反斜杠只在 $、反引号、双引号、反斜杠前面才有转义作用。
func unescapeDouble(raw string) string {
	var b strings.Builder
	for i := 0; i < len(raw); i++ {
		if raw[i] == '\\' && i+1 < len(raw) && strings.ContainsRune("$`\\\"", rune(raw[i+1])) {
			b.WriteByte(raw[i+1])
			i++
			continue
		}
		b.WriteByte(raw[i])
	}
	return b.String()
}

func matchOperator(s string) string {
	for _, op := range operators {
		if strings.HasPrefix(s, op) {
			return op
		}
	}
	return ""
}

// 以下是逐项检查的规则。

// 一律拒绝的程序及其原因。
var deniedPrograms = map[string]string{
	"xargs":     "把输入内容拼成命令执行，无法提前看清内容",
	"eval":      "把字符串当命令执行，无法提前看清内容",
	"sudo":      "提权",
	"doas":      "提权",
	"su":        "切换用户",
	"mkfs":      "格式化文件系统",
	"mkfs.ext4": "格式化文件系统",
	"mkfs.xfs":  "格式化文件系统",
	"mkfs.vfat": "格式化文件系统",
	"fdisk":     "修改磁盘分区表",
	"parted":    "修改磁盘分区表",
	"wipefs":    "清除文件系统签名",
	"shred":     "不可恢复地擦除文件",
	"shutdown":  "关机",
	"reboot":    "重启",
	"poweroff":  "关机",
	"halt":      "停机",
	"systemctl": "管理系统服务",
	"service":   "管理系统服务",
	"passwd":    "修改密码",
	"useradd":   "创建用户",
	"usermod":   "修改用户",
	"userdel":   "删除用户",
	"crontab":   "修改定时任务",
	"modprobe":  "加载内核模块",
	"insmod":    "加载内核模块",
	"sysctl":    "修改内核参数",
	"iptables":  "修改防火墙规则",
	"ufw":       "修改防火墙规则",
	"docker":    "控制宿主机上的容器",
	"podman":    "控制宿主机上的容器",
	"kubectl":   "操作 Kubernetes 集群",
	"nc":        "建立网络连接",
	"ncat":      "建立网络连接",
	"netcat":    "建立网络连接",
	"socat":     "建立网络连接",
	"ssh":       "建立网络连接",
	"scp":       "建立网络连接",
	"telnet":    "建立网络连接",
	"nmap":      "扫描网络",
}

// inlineScripts 描述各解释器"直接执行一段字符串代码"的写法。
var inlineScripts = map[string]func(args []string) bool{
	"sh":         shellInline,
	"bash":       shellInline,
	"zsh":        shellInline,
	"dash":       shellInline,
	"ksh":        shellInline,
	"cmd":        func(args []string) bool { return hasAnyFlag(args, "/c", "/k") },
	"powershell": hasAnyLower("-command", "-c", "-encodedcommand"),
	"pwsh":       hasAnyLower("-command", "-c", "-encodedcommand"),
	"python":     hasAnyLower("-c"),
	"python3":    hasAnyLower("-c"),
	"perl":       hasAnyLower("-e", "-E"),
	"ruby":       hasAnyLower("-e"),
	"node":       hasAnyLower("-e", "--eval", "-p", "--print"),
	"php":        hasAnyLower("-r"),
}

// shellInline 判断 shell 是否带了 -c 选项，包括 -lc、-ec 这类合并写法。
func shellInline(args []string) bool {
	for _, a := range args {
		if a == "--" {
			return false
		}
		if strings.HasPrefix(a, "-") && strings.Contains(a[1:], "c") {
			return true
		}
	}
	return false
}

func hasAnyLower(flags ...string) func([]string) bool {
	return func(args []string) bool { return hasAnyFlag(args, flags...) }
}

func hasAnyFlag(args []string, flags ...string) bool {
	for _, a := range args {
		for _, f := range flags {
			if strings.EqualFold(a, f) {
				return true
			}
		}
	}
	return false
}

// stdinInterpreters 是在没有脚本文件参数时从标准输入读取代码的解释器。
var stdinInterpreters = map[string]bool{
	"sh": true, "bash": true, "zsh": true, "dash": true, "ksh": true,
	"python": true, "python3": true, "perl": true, "ruby": true, "node": true, "php": true,
}

var downloaders = map[string]bool{"curl": true, "wget": true, "http": true, "https": true, "fetch": true, "aria2c": true}

func isDownloader(program string) bool { return downloaders[program] }

// readsScriptFromStdin 判断解释器是否会在没有脚本文件的情况下运行，此时它从标准输入读取代码。
func readsScriptFromStdin(program string, args []string) bool {
	if !stdinInterpreters[program] {
		return false
	}
	for _, a := range args {
		if !strings.HasPrefix(a, "-") {
			return false
		}
	}
	return true
}

// writableAbsolute 列出允许作为重定向目标的绝对路径前缀。
var writableAbsolute = []string{"/tmp/", "/dev/null", "/dev/stdout", "/dev/stderr", "/dev/zero"}

func checkRedirects(rs []redirect) Verdict {
	for _, r := range rs {
		if (r.op == ">&" || r.op == "<&") && (isDigits(r.target) || r.target == "-") {
			// 复制文件描述符的写法，不是写文件。
			continue
		}
		target := filepath.ToSlash(r.target)
		if strings.HasPrefix(target, "/dev/tcp/") || strings.HasPrefix(target, "/dev/udp/") {
			return deny("禁止通过 %s 建立网络连接", r.target)
		}
		if strings.HasPrefix(target, "/") && !allowedAbsolute(target) {
			return deny("重定向目标 %s 在工作区之外；请把输出写到工作区内的文件或 /tmp 下", r.target)
		}
	}
	return Verdict{Allow: true}
}

func allowedAbsolute(target string) bool {
	for _, p := range writableAbsolute {
		if strings.HasPrefix(target, p) {
			return true
		}
	}
	return false
}

// checkRM 拒绝递归删除根目录或用户主目录。
func checkRM(args []string) Verdict {
	recursive := false
	endOfOptions := false
	var targets []string
	for _, a := range args {
		switch {
		case endOfOptions:
			targets = append(targets, a)
		case a == "--":
			endOfOptions = true
		case strings.HasPrefix(a, "--"):
			if a == "--recursive" {
				recursive = true
			}
			if strings.HasPrefix(a, "--no-preserve-root") {
				return deny("禁止使用 rm %s", a)
			}
		case len(a) > 1 && a[0] == '-':
			if strings.ContainsAny(a[1:], "rR") {
				recursive = true
			}
		default:
			targets = append(targets, a)
		}
	}
	if !recursive {
		return Verdict{Allow: true}
	}
	for _, t := range targets {
		if isRootTarget(t) {
			return deny("禁止递归删除 %s", t)
		}
	}
	return Verdict{Allow: true}
}

// isRootTarget 判断一个删除目标是否是根目录或用户主目录。
func isRootTarget(t string) bool {
	t = strings.TrimSuffix(t, "*")
	t = strings.TrimSuffix(t, "/")
	switch t {
	case "/", "", "~", "$HOME", "${HOME}":
		return true
	}
	return false
}

// checkDD 拒绝用 dd 往设备文件写数据。
func checkDD(args []string) Verdict {
	for _, a := range args {
		if strings.HasPrefix(a, "of=") {
			target := filepath.ToSlash(a[3:])
			if strings.HasPrefix(target, "/dev/") && !allowedAbsolute(target) {
				return deny("禁止用 dd 往设备 %s 写数据", a[3:])
			}
		}
	}
	return Verdict{Allow: true}
}

// systemDirs 是不允许递归修改权限或归属的系统目录。
var systemDirs = map[string]bool{
	"/": true, "/bin": true, "/boot": true, "/dev": true, "/etc": true, "/home": true,
	"/lib": true, "/lib64": true, "/proc": true, "/root": true, "/sbin": true,
	"/sys": true, "/usr": true, "/var": true,
}

// checkChmodRoot 拒绝递归修改系统目录的权限或归属。
func checkChmodRoot(args []string) Verdict {
	recursive := false
	for _, a := range args {
		if len(a) > 1 && a[0] == '-' && strings.ContainsAny(a[1:], "rR") {
			recursive = true
		}
	}
	if !recursive {
		return Verdict{Allow: true}
	}
	for _, a := range args {
		p := filepath.ToSlash(a)
		if p != "/" {
			p = strings.TrimSuffix(p, "/")
		}
		if systemDirs[p] {
			return deny("禁止递归修改 %s 的权限或归属", p)
		}
	}
	return Verdict{Allow: true}
}
