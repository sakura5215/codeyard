package sandboxk8s

// 本文件是在任务 pod 里执行的几段 shell 脚本。
//
// 文件操作也在 pod 里执行，执行器所在的机器上没有工作区的目录。读写之前先把路径解析一遍
// （顺着链接走到最终的路径），再确认它仍在工作区里：工具给出的路径不能被用来读写工作区之外的文件。

// guardScript 解析参数里的路径并存进变量 p。路径为空时指工作区根目录。
// 路径在工作区之外时以 70 退出，路径无效时以 70 退出。
const guardScript = `p=$(realpath -m -- "${1:-.}") || exit 70
case "$p" in /workspace|/workspace/*) ;; *) exit 70 ;; esac
`

const (
	readScript  = guardScript + `exec cat -- "$p"`
	writeScript = guardScript + `mkdir -p -- "$(dirname -- "$p")" || exit 71
exec cat > "$p"`
	deleteScript = guardScript + `exec rm -f -- "$p"`

	// listScript 逐项输出 "名字 空字符 类型 空字符 大小 空字符"。类型：d 目录，f 文件，l 链接。
	// 根目录下不列出 .git。
	listScript = guardScript + `cd -- "$p" || exit 72
for f in .* *; do
  { [ "$f" = . ] || [ "$f" = .. ]; } && continue
  [ "$f" = .git ] && [ "$p" = /workspace ] && continue
  [ -e "$f" ] || [ -L "$f" ] || continue
  if [ -L "$f" ]; then t=l; s=0
  elif [ -d "$f" ]; then t=d; s=0
  else t=f; s=$(stat -c %s -- "$f" 2>/dev/null || echo 0); fi
  printf '%s\0%s\0%s\0' "$f" "$t" "$s"
done
`

	// headScript 输出工作区当前的代码版本。
	headScript = `git rev-parse HEAD`

	// ownerScript 由 owner 初始化容器执行：把存储卷的根目录交给任务用户，之后任务用户在里面读写、提交代码。
	// 1000 是 sandboxUser 的值（常量不能直接拼进字符串，写在这里；改 sandboxUser 时要一起改）。
	ownerScript = "chown 1000:1000 /workspace"

	// checkoutScript 是初始化容器执行的脚本：把仓库拉到 /workspace，建出任务使用的分支。
	// 带凭据的地址在 GIT_URL 里（只给这个容器）。拉取完把仓库里记下的地址换成不带凭据的地址，
	// 凭据不会留在工作区里。
	checkoutScript = `if [ -n "$BASE_BRANCH" ]; then set -- --branch "$BASE_BRANCH"; else set --; fi
git -c advice.detachedHead=false -c credential.helper= clone -q --depth 1 "$@" "$GIT_URL" /workspace || exit 1
git -C /workspace remote set-url origin "$REPO_URL" || exit 1
git -C /workspace checkout -q -b "$BRANCH" || exit 1
`

	// deliverScript 在任务 pod 里提交并推送改动（模型循环已经结束，pod 里只有平台发起的这一条命令）。
	// 推送凭据经 CY_DELIVER_AUTH 以 http extraheader 传入，不进任何 URL 和配置文件；
	// 命令结束后 pod 随即释放，凭据不在任何地方留存。工作区没有改动时以 42 退出，不提交不推送。
	deliverScript = `set -e
git add -A
[ -n "$(git status --porcelain)" ] || exit 42
git -c user.name="$CY_AUTHOR_NAME" -c user.email="$CY_AUTHOR_EMAIL" commit -q -m "$CY_DELIVER_MSG"
git checkout -q -B "$CY_DELIVER_BRANCH"
if [ -n "$CY_DELIVER_AUTH" ]; then
  git -c "http.extraheader=$CY_DELIVER_AUTH" push -q origin "$CY_DELIVER_BRANCH"
else
  git push -q origin "$CY_DELIVER_BRANCH"
fi
git rev-parse HEAD
`

	// reaper 是任务 pod 的 1 号进程：回收已经结束的进程，否则它们会一直占着进程号。
	//
	// 通过接口执行的命令不是它的子进程，它们结束时由各自的上层回收。命令留下来的后台进程
	//（上层的进程先结束了）会交给 1 号进程，由这里的循环回收。结束之后要等这里回收，进程才从 /proc 里消失，
	// 所以检查得很勤：命令超时被结束之后，模型紧接着查看进程时不应再看到它们。
	reaper = `import os,time
while True:
    try:
        while os.waitpid(-1, os.WNOHANG)[0]:
            pass
    except ChildProcessError:
        pass
    time.sleep(0.1)`

	// mainScript 是任务容器的启动脚本：工作区里还没有仓库时建一个空的，然后运行 1 号进程。
	mainScript = `if ! git -C /workspace rev-parse --git-dir >/dev/null 2>&1; then git init -q /workspace; fi
exec python3 -c '` + reaper + `'`

	// killLeftoversScript 结束 pod 里除 1 号进程和它自己之外的全部进程。参数是 1 号进程的进程号。
	//
	// 命令超时、或者执行器不再等待时调用。放弃等待不会连带结束 pod 里的命令：到达时限后由 pod 里的
	// timeout 结束命令，但它只管命令本身，命令带起来的后台进程、等着子进程而不肯退出的外壳都可能留下。
	// 同一个工作区里的命令是逐条执行的，所以除 1 号进程之外的进程都属于刚才那条命令。
	killLeftoversScript = `for d in /proc/[0-9]*; do p=${d#/proc/}; { [ "$p" -le 1 ] || [ "$p" = "$1" ] || [ "$p" = "$$" ]; } && continue; kill -KILL "$p" 2>/dev/null; done; true`
)
