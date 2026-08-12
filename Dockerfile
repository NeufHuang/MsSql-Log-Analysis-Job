# mssql-log-sync Flink 镜像
#
# 基于 flink:1.20.5。用途：Standalone 集群的 JobManager/TaskManager 镜像，
# 内置同步 job fat jar（已 shade 全部业务依赖 + flink-streaming-java + kafka/doris connector）。
# 项目使用 Flink 1.20.5 编译，与运行时版本一致。
#
# 镜像不包含 DB 凭据；连接配置在部署时通过挂载 /etc/mssql-log-sync/application.yaml 提供。
FROM flink:1.20.5

# 镜像默认非 root 用户 flink；lib 目录需要写权限放 job jar。
USER root

# 拷贝同步 job（fat jar，含全部依赖）到 Flink 的 user-lib 目录，
# 使任务管理器/作业提交都能找到它。
COPY target/mssql-log-analysis-job-1.0.0-SNAPSHOT.jar /opt/flink/usrlib/mssql-log-analysis-job.jar

# 配置文件挂载点说明：运行时把外部配置 bind-mount 到容器内路径，
# 例如 docker run -v /host/application.yaml:/etc/mssql-log-sync/application.yaml
# 提交命令通过 -Dconfig.file 或 args[0] 指向它。
RUN mkdir -p /etc/mssql-log-sync

# 回到镜像默认用户（flink），并保留官方入口脚本作为默认命令。
USER flink

WORKDIR /opt/flink
ENTRYPOINT ["/docker-entrypoint.sh"]
