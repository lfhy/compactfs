# 独立 fixture 的 1,024 文件热 stat 对照（2026-11-16）

每对重新创建 XFS 文件树和本地 FUSE 卷，完整预热后以相同相对路径查询，
仍观察到小热集 stat 的差距：P1/P16 的 FUSE 吞吐中位分别为 XFS 的
92.69%/93.48%，两格均 0/6 对超过 XFS。本轮没有修改产品，不能将该结果
称为提速或 XFS 目标完成。[机器可读汇总](metadata-hot1024-fresh-validation-20261116.json)
保留精确数据；前一轮复用挂载的结果见[完整预热对照](metadata-warm-matched-xfs-validation-20261116.md)。

## 正式读测

冻结 clean `c0af2fa` 源码归档，使用既有 Go 1.26.0、CGO=0、默认 Green Tea
产品 ELF；其构建来源为 clean `b1f4ede`，两者产品 Go 源码及 go.mod/go.sum
一致。helper 和 SDK 也冻结在本轮目录，未将正在开发的候选代码用于测量。

原生目录和 FUSE 后端均位于 `/data1` 的同一 XFS/NVMe。每个 fixture 含一个
目录、1,024 个空的 0644 普通文件，Nlink=1、相同 UID/GID。本地 FUSE 使用
bbolt、raw/4MiB、local worker、cached I/O，显式关闭 writeback、cache 和
metadata backup，启用现有独占 kernel metadata cache，无 history。
default_permissions、allow_other、noatime 及现有 TTL/失效策略保持不变。

P1、P16 各六对，XFS/FUSE 与 FUSE/XFS 顺序各三对。每对独立新建 native
树和 FUSE 卷，seed 后对实际目录逐一 fsync，并普通卸载 seed 挂载再重开。
各样本前执行完整的同动作 sequential 预热，然后单独启动 helper，
`cwd=各自 fixture`、`-root .`、随机 stat 5,000,000 次、`-latency=false`。
双方计时路径都是 `d000000/f000000000`，chdir/祖先解析和路径预生成不在
helper API 计时内。每对共用其 measurement 挂载，P1/P16 使用不同 fixture。

固定 CPU8–15、GOMAXPROCS=8；GOGC/GOMEMLIMIT/GODEBUG 未设置。
CPU 不独占，不执行全机 drop_caches。报告保存运行环境、实际 argv/cwd、
runner/daemon affinity、每个样本、FUSE 请求计数、日志和普通关闭状态。

| 并发 | XFS 中位 次/s | FUSE 中位 次/s | 中位数之比 | 配对比值中位数 | FUSE 正向对数 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 1,495,860 | 1,386,475 | 92.69% | 92.80% | 0/6 |
| 16 | 9,389,496 | 8,776,874 | 93.48% | 94.17% | 0/6 |

中位数之比与配对比值是不同统计量。24 个正式样本共 120,000,000 次操作，
24 次预热共 24,576 次操作，均无操作错误；本表只执行 stat，没有执行 O_PATH
查询，因此没有 O_PATH 重试可报告。12 个 FUSE 计时窗口的六类元数据请求增量
全为零，daemon NumGC 增量也均为零。后者不证明 GC CPU 为零，helper 的 GC
CPU 未单独测量。结果说明差距并非仅在前一个固定 fixture 中出现，不能据此
把全部差距归因于内核某个函数。

## 独立 perf 诊断

正式窗口后另建一对 fixture，仅 P1，各执行 10,000,000 次 stat。先保留
`perf stat -e cpu-clock,task-clock -- true` 权限探测，再以同版本自有 perf
采集 `cpu-clock`、299 Hz、frame-pointer callchain；两次 record 均退出为零。
未安装软件、修改 sysctl 或内核设置，也未重采或补样。

这是软件 CPU-clock 事件，sample period 单位为纳秒，**不是 PMU cycles**。
分母为各自 helper 的采样 period 总和，包含启动、runtime、API 和报告阶段；
不是 API-only、墙钟时间或全机 CPU 百分比。未采 daemon 调用栈或 offCPU。

| 系统 | helper 样本 | 核态 period 占比 | FUSE 内核 self | FUSE 内核 inclusive union | lost | 未解析 self/链样本 | 最大观测栈深 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| XFS | 2,055 | 65.94% | 0 | 0 | 0 | 1/1 | 28 |
| FUSE | 2,209 | 67.77% | 6.07% | 9.64% | 0 | 0/0 | 22 |

脚本 period 总和、perf report 的 event count 和 self 行总和一致，helper
exec/PID/DSO 已核对。lost=0 不保证调用栈完整；self 与 inclusive union
不能相加，也不能将两个系统的百分比相减作为精确额外成本。

FUSE 栈实际出现 `fuse_permission`、`fuse_dentry_revalidate`、
`fuse_allow_current_process`、`fuse_getattr` 和 `fuse_update_get_attr`。
不过，包围整个 perf 调用的 FUSE 快照出现 **1 次 LOOKUP**，GETATTR 等其余
五类为零；无法区分它来自 collector/setup 还是 helper 阶段，保留
`profile_not_zero_request_hot` 标记，不称整个 profile 窗口为零请求 hot。
profile 的耗时不并入正式吞吐表，函数占比也不能解释全部约 7% 的差距。

[此前内核采样](metadata-warm-kernel-profile-20261113.md)和本轮栈均说明，
内核命中不等于绕过 FUSE 的权限、dentry 和属性校验。官方
[Linux v6.12 参考源码](https://github.com/torvalds/linux/blob/v6.12/fs/fuse/dir.c#L1525)
解释这些 hook，但不代表与运行中的 vendor 实现逐行相同。本轮没有找到保留
现有权限、TTL 和一致性语义又消除这些 hook 的 mount/init 开关；未弱化
Flush/FORGET 或缓存失效，也不能据此断言性能上限。

## 校验、并发审计与证据

每对测后普通卸载，再不 reseed 重挂，核对完整成员、唯一性、类型、mode、
size、Nlink、UID/GID；同一文件系统的 inode 编号及三种纳秒时间也与 seed
后的基线完全一致，不要求 XFS 与 FUSE 的 inode 相等。含独立 profile 在内，
共 39 代挂载均正常退出/卸载，52 份 manifest、53,248 条字段记录全部通过。
结束时自有 daemon 和挂载均为空，生产 `/cpfs` 未参与。

另一个 agent 随后报告执行过 race 测试。原始工具事件记录其完整调用
（含编译）为 UTC 08:57:04.599–08:57:13.014；更早的工具 call 时间为
08:57:04.436。本轮整个运行已在 08:55:35.522 结束，保守间隔约 88.9 秒。
逐条核对全部 24 个正式及两个 profile 窗口，均不重叠；没有因此删样或补样。
这只排除了该次调用，不代表宿主无其他后台活动。最初待核实的并发疑虑保留
在离线 summary.json，summary-v2.json 和并发审计附录记录了核实结论。

原始证据根为 `/data1/compactfs-hot1024-fresh-1794819125037185269`。
源码、runner、全部日志/样本、manifest、perf.data 继续保存在该目录；
仓库 JSON 只保存小型汇总。

| 产物 | SHA-256 |
| --- | --- |
| source.tar（c0af2fa） | `e01091f40a45b13855080cc14858d27b99960493beded6d6203f24914191906b` |
| runner.py | `83aa6179f92087da75f8f4707c6616bb7d578dc26488378587ca7f0914c670f2` |
| report.json | `5c80a2e8ea71d8f5b08847345fd001a18fec580a8e0921184f3a6b9920f29b0e` |
| offline/summary-v2.json | `f8e779af7d634c451a6220037d151ecc3781e5186cf42a4c674b364bdd829655` |
| concurrency-audit.json | `bbfde8d071e09fb3c4f4647168d0fc34a0841781489c95ff00b151d046eb5ebb` |
| audit-receipt.json | `7899e3cad517fe21557d914d44c4bb2d5f63e12ebec04146b1166b142fc3bed7` |

本轮只覆盖本地独占挂载的 1,024 文件 hot stat，未测首次填充、冷态、远端
强一致、共享多 writer、命名修改或完整 xfstests。用户态 Meta 在正式热读中
没有收到逐项请求，不能用这组结果评价引擎吞吐或 Green Tea 收益。
