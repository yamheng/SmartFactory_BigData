# 1. 指定基础镜像
FROM python:3.9-slim

# 2. 设置工作目录（容器内部）
WORKDIR /app

# 3. 安装依赖库（kafka库用于发送消息）
# 为了加快速度并防止网络问题，可以换源，或者直接安装
RUN pip install kafka-python

# 4. 把当前目录下的所有文件（包括 simulator.py）复制到容器的 /app 目录
COPY . /app

# 5. 容器启动时执行的命令
CMD ["python", "simulator.py"]