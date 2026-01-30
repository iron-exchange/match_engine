FROM postgres:15-alpine

# 设置环境变量 (也可以在 docker run 或 docker-compose 中覆盖)
ENV POSTGRES_USER=postgres
ENV POSTGRES_PASSWORD=postgres
ENV POSTGRES_DB=matching_engine

# 将本地的 schema.sql 复制到容器的初始化目录
# 容器首次启动时会自动执行该目录下的 .sql 文件
COPY schema.sql /docker-entrypoint-initdb.d/
