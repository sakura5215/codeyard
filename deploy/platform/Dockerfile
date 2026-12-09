# 平台进程（接入层、执行器、计费进程、自动扩缩、假推理服务、命令行客户端）共用的镜像。
#
# 构建：bash scripts/build-images.sh（先在本机把程序编译成 Linux 版本，连同本文件放进 bin/image/，再执行这里的打包；
#       打包目录里只有本文件和编译出来的程序 linux/）
#
# 这里只做打包，不在容器里编译，也不需要联网：构建时只需要本机已有的基础镜像。
# 生产环境可以把 ARG BASE 换成任意带证书的小镜像；这里用任务镜像同一个基础镜像，是因为
# 平台进程要用 HTTPS 访问推理服务和代码仓库，基础镜像里带着根证书。
ARG BASE=python:3.12-slim
FROM ${BASE}

# 不以 root 运行。
RUN useradd --system --uid 10001 --no-create-home codeyard
WORKDIR /app
COPY linux/ /app/
USER 10001:10001

# 由各个 Deployment 指定启动哪个程序。
ENTRYPOINT []
