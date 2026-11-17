# Eventual Meta 在线快照恢复验收（2026-11-17）

本轮验证同一 Home 代数的新副本引导、日志前缀已回收后的空盘重建及 S+1 续传。
实现与配置见[一致性和恢复边界](distributed-consistency.md)，
[精简证据 JSON](eventual-meta-snapshot-validation-20261117.json)保留版本、原始报告路径、
receipt、序列、完整 KV 摘要及文件 hash。历史双 FUSE/双机报告保持原样。

产品源码为干净 `da20597a5fc5974dd562188402d305286a1ce69f`，Go 1.26.0、linux/amd64，
`CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .`。
产品 SHA256 为 `f99a05230a804f2adfdf803b86f3f3d2b8469a9e9b3aafc680b3ac86fbdbe36b`，
build info 确认 `vcs.modified=false`。签发/ACK、可恢复库替换、在线协议分别提交为
`e8d09d2`、`d49c6cf`、`da20597`；本报告是之后的文档提交，不混作产品源码版本。

## 代码检查

在该版本通过全仓纯 Go `go test ./...`、`go vet ./...`、上述构建，以及
`CGO_ENABLED=1 GOWORK=off go test -race ./fs/meta ./fs/replica ./cmd/server`。
原始日志在 `/data1/compactfs-eventual-snapshot-fuse-158r5gnf/clean-da20597-*.log`。

库回归覆盖 native/bbolt 的真实关闭重开、安装前后故障恢复、未完成候选和缺失活动路径、
旧/新 Sync 与 Close 失败、精确 Info、ACK 同步失败、丢安装回复、重复 receipt 保留后续 tail、
同 head 丢盘/旧前缀恢复、多 scope/journal 排空，以及取消/关闭的 reader 所有权。
真实回环 HMAC WebSocket 测试传输超过 2 MiB 的镜像，覆盖分块上限/offset/token/身份、
篡改声明和 ACK、未来 receipt、关闭客户端后重新拨号；清理失败测试真实制造 unlink
错误并确认停止新分配。它们不等于断电或介质故障测试。

## 双 FUSE

原始目录：`/data1/compactfs-eventual-snapshot-fuse-158r5gnf`。
同机运行一个 native Home、三份真实 Data、复制专用副本及两个独立标准 FUSE 客户端。
使用 raw、64 KiB chunk、backend fsync，关闭 staging、SSD/解码缓存和 read-ahead，
客户端元数据 TTL 为 1 秒；保留宿主页缓存。每个阶段写入两个不同 payload，合计
8 个文件、1,311,464 字节，跨挂载逐字节比较并保存 CRC32/IEEE 与 SHA256。

| 阶段 | Home sequence | peer ACK |
|---|---:|---:|
| 首次离线期间写入完成 | 21 | 0 |
| 首次追平 | 21 | 21 |
| 核对归属后 SIGKILL 副本，继续写入 | 38 | 21 |
| 同库重启追平 | 38 | 38 |
| 在线阶段完成并回收 | 55 | 55 |
| 保留旧库，以空路径启动并继续写入 | 72 | 72 |

空盘副本实际安装 S=56 的快照（50 records、3,827 bytes），再接收 57..72。
四阶段均验证两端 Create、rename、目录改名、硬链接 inode/nlink、unlink、二进制 xattr
与完整 payload。停机重开后 source ACK/head/trim 均为 72、积压为 0、pending offer 为 false；
target cursor=72，receipt 仍为 S=56，说明后续 tail 没被重复安装覆盖。

排除明确列名的复制控制桶后，两端完整原始 `(bucket,key,value)` 摘要相同：
`54913ffb47d4412a0c4066268b5f0e5f54292672b593ce3a5b6eea52b98a5073`。
包含 62 records、13 inodes、12 dentries、28 chunks、4 xattrs，schema=7、orphans=0。
这是全业务 KV 比对，包含 JSON snapshot 会省略的 xattr 原始名字和值。

13 个自有进程正常 join，两处挂载普通卸载后消失，独立 `/proc`/mountinfo 核验通过。
现有 `/cpfs` 的 mountinfo 前后完全相同，无清理错误。

## 两台物理机及 Gateway

原始目录：本机 `/data1/compactfs-eventual-crosshost-o_07uxcx`，
远端 `/root/compactfs-eventual-crosshost-_fhilp6x`。
本机 Home 与 3 Data 监听 loopback；`192.168.41.100:18101` 的 Gateway 转发到远端
`127.0.0.1:18102` 的固定 follower。SSH 只部署与监督进程，复制走真实 NIC HMAC WS，
无 SSH 数据隧道。默认文件入口不会选取 follower。

工具为 [verify-eventual-cluster.py](../scripts/verify-eventual-cluster.py)，SHA256：
`cb60311e1b2f78ee2b66b24bb1845f89e51aeea138240020746b7b583e984cc8`。
使用 raw、1 MiB chunk、无 staging/客户端缓存，按原有 RF3 backend 边界确认文件数据。
四阶段共 16 个 1 MiB payload，CRC32C 与完整字节读回均通过，不重放未知结果的写操作。

先验证初次离线和 SIGKILL/同库重启，再等待 ACK=head=trim=118、积压=0。
正常停止目标，核对归属后将旧 native 目录改名保留，以同身份和空路径启动：

- 不产生任何新 Home 修改，idle sender 仍自动安装 S=118。
- Home sequence、原 ACK、trim 和积压保持完全不变。
- 停止新副本读取持久 receipt，再重开；固定 Gateway 路由的精确 HMAC receipt 与之全等。
- 镜像为 60 records、4,230 bytes，XXH3-128=`ca78fbfdd3c84602515a0f91ee094c13`。
- 新增一个阶段后续传到 156，source ACK=head=trim=156、积压=0、pending=false；
  target cursor=156，仍保留原 S=118 receipt。

停机后完整业务 KV 摘要均为
`c80453a8a3a4b3d9ae45308eb9befa57cf9f3afdebf9622e41953508464f4d3e`，
78 records、21 inodes、20 dentries、16 chunks、16 xattrs，schema=7、orphans=0。
进程 socket 归属还核对了 `192.168.68.254:56032 → 192.168.41.100:18101`，
以及远端 `127.0.0.1:50332 → 127.0.0.1:18102`，与预期转发路径一致。

原始 runner 单次通过且 cleanup_errors 为空。补充检查逐代核对 PID/start_ticks、
SSH controller、supervisor、端口与挂载归属；SIGKILL 遗留的空私有 spool 目录保留为证据，
与活动进程/连接泄漏分开记录。补充检查的首次“目录必须为零”判据错误及修正均保留，
没有删除原始报告或测试数据。

## 范围

本轮是功能和恢复验收，未测吞吐或 XFS 对照。实机镜像较小，多分块由真实 WS 库测试覆盖；
bbolt 的替换由库测试覆盖，实机使用 native。FUSE 组服务在同机，跨机组使用 SDK/CLI；
三份 Data 在 Home 所在物理机。本轮不证明跨 Home 代数恢复、自动提升、只读副本文件服务、
跨机 Data 灾备、网络分区或断电安全。稳定 writer 锁、单 Home 写入和原 Data 确认边界保留。
