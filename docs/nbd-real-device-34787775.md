# 真实 /dev/nbd0 端到端回归（46781d8）

日期：2026-11-23。本文记录 `scripts/verify-nbd-e2e.py` 在真实空闲 `/dev/nbd0` 上的一次成功运行。它证明当前干净提交的单主机用户态块导出、ext4、冷重挂和正文持久化路径；不证明多主机块盘 fencing、物理掉电或吞吐。

## 结论

- 源码 HEAD：`46781d8401a19bcbdfd28b290ece4cdc90e2545c`，运行前 `git status --short` 为空。
- 纯 Go 构建：`CGO_ENABLED=0 GOWORK=off go build -trimpath`，ELF `go version -m` 含 `vcs.revision=46781d8...` 与 `vcs.modified=false`。
- 产品二进制 SHA-256：`4e2622b6b51903886a2e159ca6f8fd2ca37aab891f9abd6ac9e70406d721e193`。
- `report.json`：`success=true`、`cleanup_safe=true`、`errors=[]`、`cleanup_errors=[]`。
- 原始报告 SHA-256：`76063b57e619f4b523639b5e126332e8b5c57531986dd8ea1f3b707c628f9dae`。
- `server-first.log` SHA-256：`c5d43c1b9374aac71cdf660b956821f595a689f81090f02f1c8d5f0539336b4e`。
- `server-cold.log` SHA-256：`e113b95f3591a9f1fcb4a832857babb02ab1a1df2aa4ec0673f036e901b4799a`。
- 原始证据：`/srv/compactfs-xfs/disk4/cpfs-nbd-realdevice-34787775de3d972e393cbffa32bcf145/evidence/`

运行耗时 3.24 s，产品服务只在本次私有 mount namespace 内操作设备。

## 覆盖

1. 只选择 `size_sectors=0`、kernel PID=0、无 holders/partitions/mounts/openers 的 `/dev/nbd0`，并保存初始与终态设备 identity。
2. 启动产品 `compactfs blk serve`，建立一个 268,435,456 bytes 的 Local block volume，暴露真 kernel NBD 路径。
3. `mkfs.ext4` 后以 ext4 可写挂载，四个独立进程各写 16 MiB 确定性文件；文件与目录 fsync、`sync -f`、FLUSH 和 `fstrim` 完成。
4. 首次 server 统计：requests 289、write bytes 67,526,656、flushes 13、trims 29、errors 0；停止后活动 `connections=0`，设备回到 idle。
5. 同一 metadata/backend 以 cache 禁用、只读方式冷重开；`e2fsck -fn` 返回 0，四个 16 MiB 文件的 size 与 SHA-256 与首阶段逐一相同。
6. 冷阶段读取 68,657,152 bytes、flush 1 次、errors 0；停止后设备再次 size=0、无 owner/holders/partitions/mounts/openers。
7. 工具按启动时 PID/starttime/PGID/完整 argv 在 attach、SIGTERM 和终态复核 server；本次无 cleanup error。

## 运行中修复

真实运行先暴露了四个 harness 缺陷，均已分别提交，失败报告保持原样：

1. linked worktree 的 `.git` 指针文件不会产生 Go VCS stamp：改为一次性 shared clone 的 detached checkout。
2. server 停止后 `connections=0` 是活动连接计数的自然终态：改为校验 requests/write bytes/flushes/trims/errors。
3. 冷启动在子进程 exec 前会短暂读到空 argv：改为有界轮询到精确 PGID/argv。
4. 只读启动的显式空 `--cache ""` 不会出现在 `/proc/PID/cmdline`：期望 argv 按进程可见参数归一化。

## 边界

- 这是单主机 ext4 可写挂载；不能证明两台主机同时安全共享同一块盘，也没有多主机 fencing。
- 内核、宿主页缓存、NBD 服务进程和 backing 文件所在文件系统全程存活；不代表物理掉电、宿主崩溃、torn write 或控制器缓存丢失。
- 单次 4 writer、每文件 16 MiB；不是吞吐、长期压力或生产并发基准。
- 仅 Local block backend，不覆盖 RAID/EC、分布式 RF3 或 Raft Authority/WAL。
- 运行前后设备均为空闲；未断开或改写任何既有 NBD 连接。
