# Multi-Writer 五条线复盘与下一步（HEAD 563f5d75，2026-12-08）

基线：`main` 上 `563f5d75`，复盘开始时工作树干净。`5574fb4c` 之后只有证据、
计划与 codemap 文档提交，产品代码没有变化。本文件是对
[五线计划](multiwriter-five-track-plan-20261208.md)的逐条复核，把“已经闭合的
局部项”“真正还缺的工件”“下一刀落在哪个文件”分开写清楚，避免把已通过的同宿主
局部证据当成整体验收。

线程内仍只有原来那个 active goal（Authority 生产切换与 Multi-Writer 验收），
不新建第二个目标；本文件只调整执行顺序。

## 结论摘要

| # | 线 | 真实状态 | 当前硬缺口 | 下一刀 |
|---|---|---|---|---|
| 1 | HashiCorp 生产切换 | 引擎开关、mTLS、FSM、state8 rollout、真实三进程 Meta/Auth 均 PASS（scoped） | 没有一条**产品二进制 CLI** 驱动的转换执行；`step` 仍由测试进程内的库调用驱动 | 用真实 `compactfs server migration-rollout step` 子进程跑通 serving，再跑 rollback |
| 2 | started-rollback | prepare/owner/target/quarantine/End 各自与崩溃恢复闭合 | 真实 conversion receipt、target inventory、真实 target admin 生命周期 | 被 1 阻塞：需要真实转换产物 |
| 3 | 写路径性能 | 配对 A/B 证明无源码回归；4 KiB ≈ 2.3–2.5 ms/op | 基准 fixture 用内存 Data 后端，**不测数据落盘**；CPU 花在 JSON/分配 | 先补控制面分段与真实磁盘 Data 变体，再决定 group commit |
| 4 | RAID/EC 在线故障 | 在线替换 + 重建窗口写入门禁覆盖 8 种布局；Local 目录缓存自愈 | 物理设备/热插拔、真实 IO 错误、后台 rebuild | 用真实 Local 成员目录跑同一门禁（停写窗口 + 在线窗口） |
| 5 | direct/session 门禁 | session epoch、response-written、HTTP 代次、begin/prepare、publish 批次、helper 身份 | 跨 leader durable admission、全局 sync/close、Store/Raft 门禁没有逐条台账 | 先出“触发点/持久证据/失败语义”表，再补负向测试 |

## 1. HashiCorp Authority 生产切换

已闭合（scoped）：`--consensus-engine=hashicorp-raft` 在 Meta/Auth 打开 listener
前生效，拒绝身份降级；mTLS 与成员 pin 生效；真实 3 Meta + 3 Data 与 3 Auth 的
CLI/mTLS 进程测试覆盖 follower 隔离、多数派丢失、leader 拒绝与恢复；activation
readback 在 partial grant 后接受单调延续。

真实缺口只有一个，但很硬：现存的“转换”证据是测试进程里调用
`(*MigrationRollout).Step`（例如
`cmd/server/initialization_transition_rollout_process_linux_test.go` 的
`stepProcess` 仍然 exec 测试二进制 helper，再由 helper 在进程内调用库）。
`cmd/server/migration_rollout.go` 确实已经注册了 `step`、`rollback`、
`started-rollback*` 子命令，但没有任何测试用**产品 ELF** + 真实 TOML/config
跑完转换。

下一刀（按顺序）：

1. 把现有 first-start 进程夹具的配置序列化成产品 CLI 能读的 config，用
   `exec.Command(binary, "server", "migration-rollout", "step", ...)` 驱动每个
   阶段，保留现有真实 stop/fence/start/confirm 外部命令。
2. 同一套进程上跑 `rollback`（`--rollback-command`），校验 quarantine、fence
   保持、旧 writer 拒绝与重开。
3. 只有跨物理机才写跨机结论；掉电仍 OPEN。

验收：CLI 驱动的 stop→fence→start→confirm→serving 与 rollback 可重放；默认
weighted 行为不变；跨机与掉电继续 OPEN。

## 2. started-rollback 真实生命周期

已闭合（scoped）：prepare / owner-proof / target-proof / quarantine / End 的状态
机、成员集精确校验、token-absent End 崩溃恢复、retained target proof、terminal
checkpoint、凭据绑定、输入 preflight、helper 可执行身份。产品侧 target-stop
入口（`cmd/cluster/hashicorp_target_stop_*.go`）与 Auth/Meta 的 target-stop
进程测试也在。

缺口不是代码骨架，而是**真实输入**：一条从真实转换产生的 conversion receipt、
completed target inventory 和 per-member quarantine roots。合成 proof 已被
明令禁止，所以这条线天然排在 #1 之后。

下一刀：等 #1 的 CLI 转换跑出 serving 后，立刻用 live Authority 执行
`started-rollback-prepare`，校验 canonical operation 与 durable HoldStarted；然后
owner-proof → target-proof → quarantine → End 逐段推进，中途注入重启。

## 3. 写路径性能

本轮把 profile 读完了，得到一个会改变计划的事实：
`BenchmarkDirectFixedRawWriteMiss` 的 Data 三副本后端是 `backend.NewMemory()`
（`fs/cluster/files/direct_test.go:64`），RPC 是 loopback `httptest`，只有元数据
落在本地 bbolt。也就是说 2.47 ms/op 里**没有数据盘 fsync**，它不是“副本落盘慢”
的证据，而是控制面 CPU 的证据。

当前 HEAD 的 profile（disk4，`direct-write-20261208.pprof`）：

```text
2,469,246 ns/op   981,919 B/op   2,479 allocs/op
```

主要样本：

| 项 | flat | cum |
|---|---|---|
| `internal/runtime/syscall/linux.Syscall6` | 20.86% | 20.86% |
| `encoding/json.(*encodeState).marshal` | — | 16.58% |
| `runtime.gcBgMarkWorker` | — | 14.97% |
| `files.(*Server).publishCommitDirect` | — | 14.44% |
| `core.ExternalVersion` | 1.07% | 9.63%（其中 0.16s/0.18s 是 `json.Marshal`） |

单次 direct commit 至少算三次 `ExternalVersion`：snapshot 一次、事务外预检一次、
`Modify` 回调内权威校验一次；每次都要把整个 entry 编成 canonical JSON 再
SHA-256。配合 2,479 allocs/op，GC 占比到 ~15%。

因此：

- **group commit 不是当前瓶颈**。在这个 fixture 里合并没有 fsync 可合，做了也测
  不出来；必须先有真实磁盘 Data 后端的变体，才能测出固定成本里落盘占多少。
- 先做的应该是控制面：减少每 op 的 `ExternalVersion` 重算、降低分配、必要时再谈
  JSON 编码。
- 任何时候都不允许关 Sync 换吞吐；确认语义不变。

下一刀：

1. 新增一个 opt-in 的真实磁盘 Data 后端基准变体（与内存变体同窗口、同 size），
   得到“控制面 / 数据落盘”两段占比；数据只落 disk4 隔离目录。
2. 在同一变体上做一次外部版本重算的最小消除（保留事务内权威校验），配对
   A/B 报中位差；只有正向且耐久性测试原样通过才 adopt。
3. 之后才评估 group commit，且只允许合并同一持久化设备上的 fsync 窗口。

## 4. RAID/EC 在线故障与重建期写入

已闭合（scoped）：`TestArrayRebuildWindowRejectsWritesAndRestoresFullDurability`
在 raid1/5/6/10/50/60/ec 上证明——替换成员后选中它的写返回
`ErrArrayUnavailable` 且任何成员不出现 record；不选中它的 stripe 继续写；旧对象
降级可读；前台 `Repair` 后同一写成功且选中成员持分片。另修复了 Local 目录缓存把
“曾 SyncDir”误当“仍存在”导致成员树重建后永久 ENOENT 的可用性 bug。

缺口：成员仍是内存后端 + 前台 Repair，没有真实 Local 成员目录、没有真实 IO
错误、没有后台 rebuild/reshape、没有降级写。

下一刀：把同一门禁搬到真实 Local 成员目录（真实替换一棵成员树），分“停写窗口”
和“在线窗口”各跑一次，并验证重开后读回。降级写如果要做，必须先写清“ack 时保护
等级下降”的语义与崩溃矩阵；不做的结论也要写进文档。

## 5. direct/session 全局门禁

已闭合（scoped）：session epoch 本地代次、response-written 生命周期、HTTP 写
代次、direct begin/prepare、publish 批次、helper 身份。

缺口：没有任何一张表把“剩余门禁”逐条写成触发点、必须持久的证据、失败语义。
因此也无法判断哪一条已经有负向测试、哪一条根本没有实现。

下一刀：先出表（`docs/direct-session-gate-inventory-*.md`），每条给出：
触发点（哪个 RPC/生命周期事件）、必须持久化的证据（哪份状态、哪个 fence/epoch）、
失败语义（拒绝/ESTALE/Indeterminate）、现有测试位置、同宿主可验证范围。然后按
“跨 leader 后仍必须成立”的优先级补负向测试，禁止用进程内 mutex 或 TTL 冒充。

## 跨线依赖与顺序

```text
#1 CLI 转换（真实 receipt / target tree）
        └──> #2 started-rollback prepare→End
#3 控制面分段 → 真实磁盘变体 →（可选）group commit
#4 真实 Local 成员替换门禁（独立）
#5 门禁台账 → 负向测试（独立，但部分条目要等 #1 的换主场景）
```

执行顺序：**#1 → #3 分段测量 → #2（拿到真实产物后）→ #4 真实 Local → #5 台账
与负向测试**。理由：#2 的一切真实输入都来自 #1；#3 的分段结论会决定是否值得做
group commit，避免先写复杂代码再发现瓶颈不在那里。

## 不在本计划内（真实阻塞）

跨物理机网络、物理掉电与 torn write、正式性能资格、真实云 S3 条件写部署、旧
二进制在线互操作。这些需要外部环境或授权，继续以 OPEN 记录，不用模拟替代。
