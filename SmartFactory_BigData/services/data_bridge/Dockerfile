# 1. 指定基础镜像
FROM python:3.9-slim

# 2. 设置工作目录
WORKDIR /app

# 3. 安装依赖库（kafka-python 用于读 Kafka，happybase 用于写 HBase）
RUN pip install kafka-python happybase

# 4. 复制文件
COPY . /app

# 5. 启动命令（注意这里是运行 bridge.py）
CMD ["python", "bridge.py"]