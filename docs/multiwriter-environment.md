# Multi-Writer 开发环境与基线

## 2026-11-23 环境增量

- 2026-11-23 `/data1` 清理后可用空间为 1,289,692,504,064 bytes（约 1.17 TiB），已用 inode 11,316,743；清理只删除 374 个早于 2026-11-18、至少 100 MiB 的旧 `cpfs-*`/`compactfs-*` 测试草稿目录，保留证据、用户服务和活动 fd 引用。清单与 681 个浅层元数据文件归档在 `/srv/compactfs-xfs/disk4/cpfs-evidence-archive/data1-cleanup-20261123/`；`inventory-all-top-level.tsv`、`candidates.tsv`、`delete.list` 的 SHA-256 分别为 `f8a4d69c45a9901b3fb90a54ad5c1ba17fd0a080a28111f3b62aa8e40b29d346`、`dcc425553649503c3638c40feedf5f75070751104a935b60a3c2ba0eaadcf2c7`、`e5bab7fc70726e325519f449677e1b9e15b45474c9032686e56b359833c99659`。
- 2026-11-23 块层故障测试环境：具备 root、`dmsetup`（driver 4.50.0）、`losetup`（util-linux 2.40.2）、ext4 工具和 `dm_flakey`，`/srv/compactfs-xfs/disk4` 为独立 XFS。真实测试只能在该盘本次创建的 `cpfs-blockfault-*` backing/loop/dm/ext4 上进行，需私有 mount namespace、唯一名称、所有权复核和完整清理；不得与 cap1m/evidence/回环故障或高 I/O 测试并发。`error_writes` 只证明真实 fsync EIO 路径，`drop_writes` 加 SIGKILL/loop-dm 重建只证明成功返回的 payload 未持久，不能称为掉电或 torn-write 验收。
- `/data1` 为 3.5 TiB XFS；2026-11-22 正式 evidence 失败后可用空间约 102 GiB，先清理 88 GiB 废弃 benchmark 和另外 20 个旧目录恢复约 213 GiB。该天只删除 `cpfs-multiwriter-benchmark-*` 废弃工作目录，保留活动 cap1m 与全部 `cpfs-mw-evidence-*` 证据。当前大目录清理见上一条，全部证据仍未触碰。
- 大容量备用盘：`/srv/compactfs-xfs/disk4` 约 3.4 TiB 可用（XFS，独立 NVMe），可用于后续完整 evidence 或大 payload 运行；`disk1`/`disk2` 各约 2.8 TiB 可用。
- 失败 evidence 原始 JSON 已归档到 `/srv/compactfs-xfs/disk4/cpfs-evidence-archive/bd7d4b6/`，SHA-256 与 `/data1` 原文件一致。
- 1M cap 证明使用专用 `cap1m` profile：32 个独立 SDK writer 创建 1,000,000 个零字节 regular files，再测 lookup/stat c=32 和 list c=1；该 profile 不保留数据 payload，不替代数据吞吐矩阵。
- 清理或重启基准前必须用 PID/PGID 与工作目录确认没有活动子进程引用目标目录。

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
