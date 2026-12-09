-- 容器首次启动时执行：除 codeyard_test（镜像自动创建）外再建一个 codeyard 业务库。
CREATE DATABASE IF NOT EXISTS codeyard DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;
