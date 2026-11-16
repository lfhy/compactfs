# FUSE 请求缓冲池分配筛选（2026-11-16）

把 go-fuse 的 `readPool` 从 `[]byte` 改为持有切片的指针，局部每次回收减少 24B/1 allocation，但真实命名修改没有形成跨操作的稳定吞吐收益。候选未合入，生产 `/cpfs` 未改；当前同盘 XFS 差距仍然明显。完整配对、版本和证据 SHA 见[机器记录](metadata-fuse-readpool-screen-20261116.json)。

## 范围与条件

基于 `31480b4`，候选仅改 vendored go-fuse 的 `fusefd.go`、`request.go`、`server.go`，另有隔离测试。小请求仍复制到 request inline buffer；大请求持有同一个对齐缓冲，直到回复/失败清理后才归还。短读和 read 错误仍各归还一次；新 wrapper 计入请求字节预算，amd64 每个完整预留净增加 8B。没有改变 RawConn、reader、通知、权限、lookup/FORGET、TTL 或提交边界。

两份独立工作树统一以纯 Go、`GOWORK=off`、`-trimpath -buildvcs=false` 构建。baseline ELF SHA `e5bf5d49f460c13fe031164e62aa0b98349396d0001ec4e25e7ccbad23499401`，candidate 为 `75b52af5e10ba2e3e885c2738f18aeaa48af6fdd2280af28218ed8367a509533`；各 1548 项源码清单事后逐项复核，差异仅上述三个生产文件和 screen 测试。每代 daemon 的 `/proc/PID/exe` SHA 与对应 ELF 一致。

主机 Xeon Gold 6336Y、Linux `6.12.0-211.73.1.el10_2.x86_64`、Go 1.26.0。FUSE 和原生目录均在 `/data1` 的 `/dev/nvme3n1` XFS 上。每格新建独立卷/目录，raw、4MiB chunk、本地 bbolt，关闭 writeback、staging、history 和 metadata backup；独占元数据缓存 1h，保留 default_permissions、noatime 和默认 PLUS。没有全机 drop_caches；宿主页缓存保持现状。daemon/helper 继承 CPU affinity 0–95，GOMAXPROCS/GODEBUG 未设置，没有独占 CPU。

复用同一个冻结 `namespace_mutation_ops` 及源码，每格 30,000 次，CREATE 包含 close；helper 保留逐项名字构造和延迟采样。准备和全量校验在 API 时钟外。三轮交错 AB/BA；每对一侧插入一个同形状 XFS 控制，位置随轮次轮换。这是短窗口筛选，三对不能建立稳定置信区间，也不与旧报告的绝对速率混算。

## 全部六格结果

| 操作 | 并发 | baseline 中位 ops/s | candidate 中位 ops/s | XFS 中位 ops/s | 配对变化中位 | 胜出 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| create-close | 1 | 13,292 | 13,551 | 70,368 | +0.622% | 3/3 |
| create-close | 16 | 16,528 | 16,736 | 60,048 | +1.374% | 3/3 |
| unlink | 1 | 27,427 | 28,313 | 99,115 | +2.923% | 3/3 |
| unlink | 16 | 26,825 | 27,080 | 54,859 | +0.322% | 2/3 |
| rename | 1 | 13,756 | 13,490 | 86,477 | −0.385% | 1/3 |
| rename | 16 | 15,763 | 15,886 | 56,889 | +0.782% | 2/3 |

配对中位不是组中位之比。rename P16 第三对回退 9.848%，未追加轮次追正。FUSE API 最短 1.0595s，XFS 最短 0.3017s；各格 API 时间、单独的目录 fsync 时间和全部配对保存在原始及派生报告中。候选不会省掉内核发来的请求，不能将局部分配减少写成 XFS 达标或声称它解释了总差距。

## 校验与失败保留

36 个 FUSE 样本共 1,080,000 次修改，18 个 XFS 控制共 540,000 次，全部零错误。计时后真实目录 fsync，再核验队列/raw pending 和 queue errors 为零。关闭后无 reseed 重开原卷，完整核对名字、数量、普通文件类型、0644、size=0、Nlink=1 和 inode；rename 另与原名字的 inode 对照。72 代 daemon 均普通卸载、进程退出 0；这不是断电验证，也没有单独观测 ServeDone。

首 attempt 在 FUSE timed API 前因关闭 writeback 时 `cpfs sync` 返回 503 而失败，已完成的一个 XFS 控制与原失败日志完整保留在外层目录，不混入正式统计。正式 runner 独立改用目录 fsync；没有把 503 写成成功同步。生产二进制、配置和 `/cpfs` 挂载守卫一致，自有 PID、挂载与诊断 socket 无残留。

候选 `go test ./export/fuse` 通过；隔离 go-fuse 测试覆盖 8/64/127/128/129/256/4096 字节输入、inline/borrowed 所有权、归还计数及 closed-fd read 错误，普通/race 均通过。`sync.Pool` 局部基准为 baseline 42.47–45.14ns、24B/1 alloc，candidate 12.19–12.21ns、0B/0 alloc；它不包含完整请求或内核往返。本轮没有运行完整根测试、late-reply 门控或完整 xfstests，拒绝的候选不作为兼容性认证。

证据根为 `/data1/compactfs-readpool-screen-du_5l3w2`。正式 `formal/report.json` SHA `38d22302320495c0ed3e0cb9d30ee10fe7db91dc306fce3a3edbba329d485511`；`formal/audit.py`、`audited-summary.json`、`receipt.json`、源码清单、构建信息和原失败均由机器记录绑定。主线继续使用原缓冲池。
