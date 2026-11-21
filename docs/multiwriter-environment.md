# Multi-Writer 开发环境与基线

实际检测（2026-11-21，本机）：

| 项目 | 检测结果 |
| --- | --- |
| OS / kernel | AlmaLinux 10.2，Linux 6.12.0-211.73.1.el10_2.x86_64 |
| CPU / 内存 | 两颗 Intel Xeon Gold 6336Y，48 物理核 / 96 逻辑 CPU；系统可见 439 GiB，无 swap；当前会话 cgroup 未设置 CPU quota 或内存上限 |
| 文件系统 | 工作目录与 `/data1` 均为 XFS；检测时分别可用约 296 GiB 和 222 GiB |
| 工具 | Go 1.26.0，Git 2.52.0，Python 3.14.8，fio 3.36，gcc，dnf，ip/tc 6.17.0，nft 1.1.5，fusermount3；pprof 由 `go tool pprof` 提供 |
| 设备 | 已有可用 `/dev/fuse`；未发现 `/dev/nbd0`，不对已有设备实施初始化 |
| 基线部署 | 本主机 loopback TCP 动态端口：3 Gateway + 1独立 Auth + 1 Meta + 3 Data + 2 个以上 FUSE 客户端进程；单 voter Meta/Auth；独立 Local Data 目录，RF3，raw 1 MiB 固定窗口，backend sync；本轮不含 RAID/EC、网络隔离或投票多数丢失 |

实际生产二进制对应干净基线 `51f9b7e`，SHA256 `be049ad093ee56200d075f699676d009eb61979d3e2dfa48db0241a340505add`。以下命令已执行：

```sh
CGO_ENABLED=0 GOWORK=off go test ./...
CGO_ENABLED=0 GOWORK=off go vet ./...
WORK=$(mktemp -d /data1/cpfs-multiwriter-XXXXXX)
CGO_ENABLED=0 GOWORK=off go build -trimpath -o "$WORK/compactfs-base" .
python3 scripts/verify-gateway-cluster.py --binary "$WORK/compactfs-base" \
  --work-root "$WORK" --mib 1 --report "$WORK/gateway-base.json"
```

此次 `WORK=/data1/cpfs-multiwriter-Racp62`，报告 `success=true`。验证三个网关入组与持久路由、独立 Data 注册、两个 FUSE 端的 direct/proxy 双路径与完整数据校验、RF3 去重既有 payload 数和字节不变、删除首个文件不影响另一引用、Auth 和 Gateway 分别 SIGKILL 后重启恢复。具体服务动态端口、目录和启动命令在本机报告；不将报告或该目录内的生成凭据提交。全量 Go 测试部分命中缓存。这一轮不是性能测试、跨物理机测试或 Meta 选主测试。

复现建议：按系统包管理器准备 Go（不低于 go.mod）、Git、Python 3.11+、fuse3、fio 和 iproute；没有物理测试节点时使用本地独立 PID/TCP/磁盘目录。没有可隔离的 netns 时，用只绑定自有端口的 TCP 故障代理。每次使用新的工作目录与生成的短期测试身份；先等待 runner 回收其 FUSE 挂载和子进程。保留原始日志后只处理对应 owner 标记目录，勿复用生产数据目录或更改宿主路由。部署与正式恢复见[加权集群部署](weighted-deployment.md)。
