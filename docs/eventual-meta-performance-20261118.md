# Eventual Meta 性能基准（2026-11-18）

当前 native Home 的热点单键本地持久提交为 **13,332 次/s（256B）**、
**5,461 次/s（4KiB）**；单副本后台追平为 **2,444 / 1,047 事件/s**。
本地提交与远端确认已经分离，但逐事件复制仍可能落后于本地生成速度。
这两组分别测量，不能相减为同时运行时的精确积压增长率，也不能换算成 FUSE 文件操作数。

完整样本、命令、最小值/最大值、CPU 进程用量、校验与 hash 见
[证据 JSON](eventual-meta-performance-20261118.json)。
原始目录：`/data1/compactfs-eventual-perf-20261118/run-uMrR59`。
本次只增加测量工具和证据，没有修改产品运行时或部署 `/usr/bin/compactfs`。

## 固定条件

- 干净测试源码：`268ebfb463938c78eb7c9f1518b2b1a94f144ddd`；运行时实现仍是 `da20597`。
- 测试二进制 SHA256：`e887948099cd0c89989cfc4d014ab2b9c57e64506967e7f2f4745ec32258e30b`。
- Go 1.26.0、linux/amd64、`CGO_ENABLED=0 GOWORK=off`，默认 GC；Linux `6.12.0-211.73.1.el10_2.x86_64`。
- Xeon Gold 6336Y，CPU 8–15、`GOMAXPROCS=8`；亲和性不代表整台机器独占。
- 所有库和 spool 在 `/data1` 的独立临时目录，底层为单 NVMe `/dev/nvme3n1`、XFS。
  保留宿主页缓存，不执行全局 drop_caches。Home 与副本共用这块盘、同一测试进程。
- 默认 `SyncInterval=50ms`，保留产品路径的显式 Sync：Home 提交、receiver status、
  receiver apply 和源 ACK。没有通过关闭持久化或校验提高分数。
- 一个 Home、一个复制专用副本、一个事件在途；使用真实 HMAC WebSocket。
  Gateway 组另加一个本机反向代理，没有 gateway peer hop、TLS 或跨机链路。
- 只测元数据 KV，chunk/codec、Data backend、压缩卡均不参与。

正式各组串行运行。首轮 `snapshot` 尚未退出时误启动 `profile-event`，两者输出完整保留，
均排除；以独立重跑的 `snapshot-final`、`profile-event-final` 为正式证据。
更早 `/tmp`/SyncAlways/内存快照探索结果也不混入下表。

## Home 本地持久提交

每格 2,000 次、三轮，表中为各轮平均吞吐的中位数。P1 是一个调用者，P8 是八个调用者，
两者 `GOMAXPROCS` 都为 8。业务始终覆盖同一热点键；Home 额外生成真实持久 outbox，
没有发送器、ACK 或回收。它是复制账本成本对照，不是 CREATE/RENAME 或大库随机写入测试。

| 引擎 | value | 普通 Update+Sync P1 | Home P1 | Home P8 |
|---|---:|---:|---:|---:|
| native | 256B | 23,654/s | **13,332/s** | 12,681/s |
| native | 4KiB | 16,418/s | **5,461/s** | 5,486/s |
| bbolt | 256B | 35,293/s | 8,101/s | 8,166/s |
| bbolt | 4KiB | 27,555/s | 3,370/s | 3,291/s |

Home 仍经串行准入，P8 没有明显扩展；普通 base 的并发 Sync 可以共享屏障，不能当作与 Home
完全相同的语义工作量。native Home P1 的每次平均耗时中位为 75.0 / 183.1µs，
不是延迟分位数。256B/4KiB 每事件 outbox 计费约 859 / 7,687 字节，2,000 事件分别累计
1,718,893 / 15,374,893 字节；不是数据库物理占用量。测试上限为 1GiB，实际未触及生产默认
256MiB 的反压阈值。停表后检查全部提交数、业务值、Home/head 和离线 ACK=0。

## 逐事件复制和积压追平

完整往返是 `Home.Update → status RPC → apply RPC → target Sync → source ACK Sync`，
没有事件合批。先预热八个事件，每格计 500 次，下面是这一轮的观察值。
P99 只由约五个尾部样本决定，不能作为稳定 SLA。

| 引擎 | value | 完整往返事件/s | P50 | P95 | P99 |
|---|---:|---:|---:|---:|---:|
| native | 256B | 1,784 | 480µs | 830µs | 3.527ms |
| native | 4KiB | 874 | 1.087ms | 1.418ms | 1.587ms |
| native | 64KiB | 101 | 9.731ms | 10.719ms | 11.544ms |
| bbolt | 256B | 1,734 | 541µs | 890µs | 1.127ms |
| bbolt | 4KiB | 762 | 1.284ms | 1.676ms | 1.807ms |
| bbolt | 64KiB | 94 | 10.538ms | 11.554ms | 12.389ms |

后台追平先建立 WS，再在计时前本地提交 100 事件，计时只包含逐次投递和持久 ACK。
每格三轮；吞吐和 P99 均为各轮对应指标的中位数，不是合并后的分位数。

| native value | 追平事件/s | P99 | 100 事件追平耗时 |
|---|---:|---:|---:|
| 256B | **2,444** | 558µs | 40.9ms |
| 4KiB | **1,047** | 1.339ms | 95.5ms |
| 64KiB | 122 | 9.735ms | 817.7ms |

业务数据、目标 position 与源 ACK 全部匹配。每轮 head 保持 101，ACK 从 1 到 101；
ACK 本身不删共享 outbox，计时后按唯一完整 peer 集合 Prune，才确认 `Bytes=0`。
不能把这些小规模、单 peer、同盘结果当作多副本并发持续容量。

## Gateway 本地转发成本

native，同一完整往返，每格 100 事件、五轮、四个预热事件；表中为各轮指标的中位数。
每格没有随机交错，属于本机路由成本描述，不给出普适开销上限。

| value | 直连事件/s | 单 Gateway 事件/s | 吞吐变化 |
|---|---:|---:|---:|
| 256B | 1,979 | 1,801 | −9.0% |
| 4KiB | 867 | 832 | −4.0% |
| 64KiB | 101.6 | 100.1 | −1.5% |

这一组没有服务间 mesh-key 签名、Gateway peers、公网证书或真实 NIC；
不能据此推断跨区 RTT 和公网吞吐。现有 sender 每事件先 status 再 apply，
跨机 RTT 的影响需要另外实测。

## 快照捕获、安装与完整重建

固定 1k/10k/50k 个 KV，键为 `k%08d`，每值 128B，内容确定且不同；
镜像分别为 175,089 / 1,750,089 / 8,750,089 字节。
每格三轮、每轮三次，表中为各轮平均耗时和吞吐的中位数。

以下是 50k 条、8.35MiB 镜像：

| 阶段 | native 时间 / 吞吐 | bbolt 时间 / 吞吐 |
|---|---:|---:|
| Home 捕获到 discard | 9.47ms / 880.8MiB/s | 7.49ms / 1,113MiB/s |
| 本地磁盘 spool 准备 | **162.3ms / 51.4MiB/s** | 161.8ms / 51.6MiB/s |
| 新目标安装 | 89.6ms / 93.2MiB/s | 115.8ms / 72.1MiB/s |
| 完整 RPC 重建 | **712.9ms / 11.7MiB/s** | 未测 |

discard 只测 Sync/View、结构验证、编码与 XXH3 下界。spool 增加真实文件写入、Sync、
大小核对和 rewind；其 Sync 在 Home 捕获门禁释放后进行。未测 core quiesce 和脏数据排空，
所以 162.3ms 不是应用完整暂停时间。

新目标安装从已有内存镜像构建独立数据库，包含校验、持久 receipt、关闭重开和发布。
RPC 则每次使用新的连接，包含源磁盘 spool、1MiB HMAC 分块、目标 spool Sync、
ReplicaStore 原子替换及源持久 ACK；不是纯网络传输带宽。
native 完整重建的 1k/10k/50k 耗时分别为 **17.6 / 149.8 / 712.9ms**。
它使用空闲 KV 夹具，没有正在写文件的客户端。

所有安装均停表后独立核对完整 KV、精确 Info/receipt/position；RPC 组另核对源 ACK、
pending offer 清除与源 spool 删除。产品安装过程在 staging 库采用 SyncNever 批量导入，
之后显式 Sync、关闭重开与持久发布；测试沿用完整过程。50k RPC 每次累计分配约 247.6MB；
这是 `B/op`，不能当作峰值内存。

## 瓶颈证据与下一步

原始 `event-final.cpu.pprof`、`spool.cpu.pprof` 及对应 top 文本的 hash 已记录。
profile 收集范围包含准备和验证；CPU 采样占比不能当作墙钟占比或预期提速。

- 4KiB 事件 profile 中，`json.appendCompact`、`json.checkValid` 的 flat CPU 分别约
  14.8% / 9.2%，通用 syscall 约 15.5%；SHA256 压缩函数约 2.0%，XXH3 AVX512 约 0.6%。
  这些单函数不能代表完整认证/哈希成本，但支持先研究重复 JSON 扫描和复制往返。
- 50k spool profile 中，syscall flat 约 62.6%，`os.File.Write` 累计约 68.0%，
  与 discard/spool 的大差距一致。源码按 record 多次小写，优先验证有界缓冲写入，
  保留完整 flush、Sync、错误传播和 Reader 所有权。
- 后台逐事件 status/apply、落盘和源 ACK 的串行成本明显。后续可验证有界事件批量、
  二进制载荷与每批持久确认；必须保留精确事件身份、顺序、幂等和 ACK 持久边界。

这些是下一步候选，本轮没有实现或宣称优化收益。原有
[本地 FUSE/XFS 热元数据结果](metadata-warm-matched-xfs-validation-20261116.md)
是另一种缓存和确认口径，本轮没有重测 XFS，也没有证明远端 FUSE 性能达到该基线。

## 复现和检查

从仓库根执行，选择一个全新的 `/data1` 自有目录作为 `PERF_DIR`。测试关闭会清理自己的库，
保留二进制和报告。不指向现有卷、挂载或块设备。

```bash
PERF_DIR=$(mktemp -d /data1/compactfs-eventual-perf-XXXXXX)
mkdir "$PERF_DIR/tmp"
export TMPDIR="$PERF_DIR/tmp" GOMAXPROCS=8 CGO_ENABLED=0 GOWORK=off
go test -c -o "$PERF_DIR/replica.test" ./fs/replica
taskset -c 8-15 "$PERF_DIR/replica.test" -test.run='^$' \
  -test.bench='^BenchmarkEventualHomeCommit$' -test.benchtime=2000x -test.count=3 -test.benchmem
COMPACTFS_EVENTUAL_PERF=1 COMPACTFS_EVENTUAL_PERF_SAMPLES=500 \
  taskset -c 8-15 "$PERF_DIR/replica.test" \
  -test.run='^TestEventualReplicationLatency$' -test.count=1 -test.v
COMPACTFS_EVENTUAL_PERF=1 taskset -c 8-15 "$PERF_DIR/replica.test" \
  -test.run='^TestEventualBacklogDrain$' -test.count=3 -test.v
taskset -c 8-15 "$PERF_DIR/replica.test" -test.run='^$' \
  -test.bench='^BenchmarkEventualReplicationGateway$' -test.benchtime=100x -test.count=5 -test.benchmem
taskset -c 8-15 "$PERF_DIR/replica.test" -test.run='^$' \
  -test.bench='^BenchmarkEventualSnapshot(Capture|Install|RPC)$' -test.benchtime=3x -test.count=3 -test.benchmem
```

原始 runner 的进程 JSON 漏记 opt-in 的两个环境变量，argv 单独重跑会跳过测试；
上面的命令和证据 JSON 已补充实际参数，原始记录不改写。运行普通/race 测试时不取性能数字。

`go test ./fs/replica`、`go vet ./fs/replica`、该包 race、全部新基准 1x smoke，
以及 opt-in latency/backlog 和 Home 并发分支的额外 race 均通过。
`/cpfs` mountinfo 在各组前后逐字相同，没有重挂、清理用户数据或改变生产配置。
