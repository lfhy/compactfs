# Writer Lease 的 WAL-only 原子 Apply

一次常规新文件写仍包含 create、lease acquire、placement publish、namespace commit、
lease cleanup 等应用命令。这里仅减少纯 RAM、可完整从 Authority WAL/snapshot 重建的
Writer Lease 域在 Apply 阶段的本地同步事务。原生 namespace/placement/Auth 数据库仍使用
原 Register/Apply 和原先的持久化顺序。

## 接口与确认边界

[Authority.RegisterWALOnly](../fs/cluster/authority/authority.go)在共识启动前一次注册
原 Apply 和 Stage。新增公开 Go 类型 `StageApplyFunc`、`StagedApply{Publish,Discard}`
只属于本地 FSM 接线，没有新增 RPC 或更改 peer wire、Entry、Lease event、快照、卷版本。
生产只有 [writerlease.New](../fs/cluster/writerlease/manager.go)选择此路径，weighted 和
HashiCorp 的串行 Apply 复用同一实现；生产默认 engine 保持 weighted。

[快路径](../fs/cluster/authority/wal_only.go)仅处理 fresh commit：原先无 Pending，
Last=Committed=Applied，序号和 hash/Previous/大小都已验证。先序列化精确 Entry，
再借只读 payload 给 Stage。Stage 完成既有事件校验并持有有界未发布 delta，可以借出域锁；
不得写可见状态、做 native I/O 或递归 Authority。默认同步 bbolt 事务同时写 Entry、
Last/Committed/Applied/DomainApplied 和 HashiCorp FSM hook 水位。事务成功后恰好选择一次
Publish，先更新 Lease RAM 并释放锁，再发布 Authority RAM 状态。

提交后即使调用方取消，也必须完成无 I/O、无可恢复错误、不可取消的 Publish。
事务失败只 Discard。Stage 失败、提前取消或 ownership 不完整时，尝试持久保留 Raft
已决定的原 committed/Pending journal，便于按原 Apply 恢复；若补写事务本身也失败，
返回合并错误并保持 fail closed，由共识 WAL 恢复，不能宣称本地 Pending 已落盘。
旧 pending、abort、重复序号仍走原路径。
原 Apply 必须对 Authority 已核实的同一 journal 序号幂等，见前置独立
[恢复修复](writerlease-replay-idempotence-20261126.md)。本地 FSM Apply 返回成功不自动等于
writer RPC 已收到 ACK，原 ErrIndeterminate 语义保持。

[Lease Stage](../fs/cluster/writerlease/stage_apply.go)只记录受影响的 remove IDs、至多一个
replacement，或 Fence 的预分配空 map；既有 epoch/fence/owner/范围/容量校验通过后才发布。
错误不提前删除 lease，重复 remove 不虚增容量。Apply 阶段不再复制整个活动 map，
但 Acquire prepare 仍 cloneState，Stage 仍遍历活动 lease，Publish 的 map 插入也可能分配。
持域锁跨同步事务的尾延迟由实测约束，不能宣称整个写路径 O(1) 或无分配。

Sync、quorum、RF3 receipt、native mapping admission、Lease 期限及旧 writer fencing 保留。
这是单条命令本地事务合并，多命令 group commit 仍未完成。没有新增存储选项或 CLI flag；
已有 FUSE/Afero/NBD 共用核心及既有分布式 Files 接线，未增加协议专属实现。

## 因果与恢复回归

实际 bbolt Tx.ID 证明 opted-in fresh Apply 使用一笔 Authority 写事务，原 native 域仍两笔，
另有实际 native DB 事务。weighted 和 HashiCorp FSM hook 两个入口覆盖回滚、FSM hook
失败、Stage 取消、提交后取消和资源 exactly-one finish；另覆盖 snapshot/tail 与注册时机，
真实启动后的注册拒绝用例使用 weighted runtime。
仅禁用快路径的隔离负控在两个入口都实际报告两笔而失败；仅把 Publish 移到事务前的负控
在两个入口都因回滚后 RAM 已改变而失败。恢复全部源码后同一断言通过。

六个实际 SIGKILL 用例覆盖 weighted/Hashi 本地 FSM 的提交前、提交后 RAM 发布前和
本地 Apply 成功返回后，重新打开 journal 两次重建 RAM。它们不是 writer RPC ACK、
多 voter 同断点、跨机或物理掉电证明。另用真实单 voter mTLS HashiCorp runtime，
在真实 Node.Close 生命周期取消下验证 strict 原 Apply 失败封闭、可幂等原 Apply 恢复；
真实 Manager 的 StageErr 与实际 Authority.Close 也验证恢复。第一版 Lease 重放负控失败
和最初 snapshot fixture 缺 watermark 的失败原样保留，修复后测试未删除。

独立根与原始日志留在 disk4：
`/srv/compactfs-xfs/disk4/cpfs-lease-journal-20261126._banc_n4`。
源码、负控、完整门禁、真实产品门禁及性能对照见
[机器记录](writerlease-wal-atomic-apply-20261126.json)。

## 最终主树与真实产品门禁

前置独立提交为 `ba6058d`（原 Apply 幂等恢复）和 `fac94af`（短节点租约退避）。
最终主树受影响 Authority/Lease 测试 wall 31.126 s，全仓 test 31.321 s，七包 race
44.683 s、vet 0.832 s、纯 Go build 1.350 s，均 exit 0。普通 CGO_ENABLED=0、
race=1，全程 GOWORK=off；测试数据和短 TMPDIR 均在 disk4。

独立 fac94af archive 加同一七文件生产补丁、五个新测试，与主树 713 个生产输入、
1,359 个 Go/根 go.mod/go.sum 输入逐项相同；另绑定 go-fuse 的两份嵌套 module 元数据。
实际三 Meta、三 RF3 Data 的 weighted 产品回归普通 12.411 s、实际 race 产品+harness
39.044 s；HashiCorp Linux netns 普通 21.331 s、实际 race 产品+harness 25.964 s，
全部通过，源码/ELF 前后 SHA 一致，自有进程、端口、挂载、网络清理通过。
weighted 使用 TCP relay DROP/受控重开，HashiCorp 使用真实 namespace/veth，均限同宿主。

最初七包 race 的 namespace 备份后 team-b 写入曾返回通用 Data 403；原日志没有
AuthCode，发生在恢复新组之前。独立 target 各一次 PASS 不足以归因，历史事件仍 open。
节点退避的确定性缺陷已单独修复，见 [fac94af 证据](node-registration-backoff-20261126.md)。
最后上述完整 race 通过，不把它倒推为原事件已精确归因。

## 固定工作量 A/B

基线是 clean `fac94af`，候选为同基线加七生产文件补丁。计划在任何计时前固定，
顺序 base1/candidate1/base2/candidate2；较早两个计划均未执行计时，原件保留。
每轮实际三个等权 Meta（1/1/1、优先级 100/80/60）、三个 RF3 Data、一个单 voter
Auth 和 Gateway。每轮各 400 次 c=1/c=8，256 B、fixed 1 MiB/raw，每次完整
CreateData + WriteAt + Sync(true) + Close。GOMAXPROCS=2、GOGC=200，未 drop cache，
保留共享主机既有负载；测量窗口无其他本任务 Go/基准，SDK build 在窗口前执行。

| 并发 | 基线两样本 ops/s | 候选两样本 ops/s | 中位数观察变化 |
|---|---|---|---:|
| 1 | 106.728 / 106.895 | 106.939 / 108.311 | +0.76% |
| 8 | 131.941 / 131.765 | 131.043 / 128.211 | -1.69% |

3,200 次 measured 写入均成功。这个小矩阵每侧只有两个样本，单并发变化很小，
八并发还观察到小幅回退，不能认定整体吞吐收益或稳定性能变化。真实事务计数减少，
但五条应用命令与串行 quorum 成本仍在；正式旧/current 约 24.5 倍写差距仍未关闭，
不能将不同提交的小矩阵百分比累计成当前性能结论。

RF3 最终对象 path/SHA 对应与抽样完整读回是额外正确性检查，不是逐次成功操作的
持久 receipt 审计。原始报告、worker、配置及进程清理证据留在隔离根；实际计数和独立
核对见机器记录。本步未增加正式旧/current、100k/1M 对照、跨物理机或掉电资格。

独立审计 941 项检查、0 issues，绑定 616 份工件，root 已逐份重算全部 SHA。
实际另有 3,456 条 setup-only 记录，总计 6,656 条；104 次完整写入抽读，
最终 19,200 个物理 RF3 文件全部路径/SHA 相关，32 个服务进程代际与 32 个端口
清理通过。它们是最终状态和抽样检查，不能升级为逐次 receipt 的掉电持久性资格。
审计第一轮因 wall 独立舍入及错误要求跨 variant SDK ELF 相同而 FAIL，原件保留；
修后仅按字段声明的舍入精度核验严格区间，并逐 variant 绑定源码、构建与 ELF，
未改变 workload、配置、raw 或断言所需的确认边界。

主树构建与测量 ELF 分别绑定：主树有 fac94af/modified 的 VCS 设置，detached
测量二进制没有该设置，SHA 不相同；生产源码逐项相同，不假定两 ELF 字节相等。
