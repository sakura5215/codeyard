# 任务容器使用的镜像：任务代码在它里面执行。
#
# 构建：docker build -t codeyard-sandbox deploy/sandbox
# 使用：SANDBOX=docker SANDBOX_IMAGE=codeyard-sandbox
#
# 平台对镜像的要求很少，可以换成任何别的镜像，只要里面有 sh、timeout（coreutils）和 /proc：
# 平台用 sh 执行命令，用 timeout 限制命令的运行时间，用 /proc 查看和结束超时的命令。
# 这里在 Python 的基础上补上代码任务常用的几样工具：git（工作区是一个代码仓库）、
# curl、编译 C 扩展用的工具链。体积约 700MB，不需要编译 C 扩展时可以去掉 build-essential。
FROM python:3.12-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends git curl ca-certificates build-essential \
    && rm -rf /var/lib/apt/lists/*
