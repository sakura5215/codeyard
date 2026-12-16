#!/usr/bin/env bash
# Build the images the platform runs on.
#
#   codeyard-platform  接入层、执行器、计费进程、自动扩缩、假推理服务、命令行客户端（deploy/platform）
#   codeyard-sandbox   任务代码运行的镜像（deploy/sandbox）
#
# Usage: bash scripts/build-images.sh [--load]
#   --load  额外把两个镜像放进本机的 kind 集群（集群名 codeyard），供集群里的节点直接使用。
set -euo pipefail
cd "$(dirname "$0")/.."

echo "== compiling Linux binaries into bin/linux/ =="
mkdir -p bin/linux
# 开发在 Windows 上进行，平台运行在 Linux 上：在这里交叉编译，镜像里只放编译结果。
# CGO_ENABLED=0：不依赖基础镜像里的系统库。
for cmd in gateway worker billing autoscaler fakellm cyclient; do
  GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o "bin/linux/$cmd" "./cmd/$cmd"
done

echo "== building codeyard-platform =="
# Only the compiled programs go into the image: the build context is a small directory holding
# the Dockerfile and bin/linux/, so nothing else from the repository is sent to Docker.
mkdir -p bin/image
rm -rf bin/image/linux && cp -r bin/linux bin/image/linux
cp deploy/platform/Dockerfile bin/image/Dockerfile
docker build -q -t codeyard-platform bin/image

if ! docker image inspect codeyard-sandbox > /dev/null 2>&1; then
  echo "== building codeyard-sandbox (deploy/sandbox) =="
  docker build -q -t codeyard-sandbox deploy/sandbox
fi

# kind 导入镜像时会先导出一份镜像包，放在它认定的系统临时目录里（名字以 images-tar 开头的文件夹），
# 导入完成后本应自己删掉，但在 Windows 上会留下来，每导入一次多占几百 MB。
# 这里把导入时的临时目录指到项目自己的 data/tmp（不进版本库），导入之后清掉里面新建的文件夹；
# 脚本中途退出时也会清理。只删这个目录里以 images-tar 开头的文件夹。
load_tmp="data/tmp"
mkdir -p "$load_tmp"
# kind 是 Windows 程序，临时目录要给它 Windows 能识别的写法。
load_tmp_abs="$(pwd -W 2>/dev/null || pwd)/$load_tmp"
cleanup_tar_dirs() { rm -rf "$load_tmp"/images-tar*; }
trap cleanup_tar_dirs EXIT

# load_image 把一个本机镜像放进 kind 集群的每个节点，节点上的任务 pod 就能直接用它，不需要从外网拉取。
load_image() {
  if TEMP="$load_tmp_abs" TMP="$load_tmp_abs" kind load docker-image "$1" --name codeyard > /dev/null 2>&1; then
    echo "loaded $1"
    return
  fi
  # kind load loads every platform in the image. Some images in the local store refer to content for
  # other platforms that is not there, and that import fails. Then export this platform only and
  # import it directly into each node.
  for node in $(kind get nodes --name codeyard); do
    docker save --platform linux/amd64 "$1" \
      | docker exec -i "$node" ctr --namespace=k8s.io images import --digests --snapshotter=overlayfs - > /dev/null
  done
  echo "loaded $1 (this platform only)"
}

if [ "${1:-}" = "--load" ]; then
  echo "== loading images into the kind cluster =="
  for image in codeyard-platform codeyard-sandbox apache/kafka:3.9.0 mysql:8.0 redis:7-alpine; do
    load_image "$image"
    cleanup_tar_dirs
  done
fi
echo "== done =="
