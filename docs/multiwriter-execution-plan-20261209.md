# Multi-Writer 剩余工作执行计划（2026-12-09，HEAD `1f2c0aa5`）

本文件只做两件事：核对五条线还缺什么，把它们拆成可独立提交的工作包。不新增 PASS；
事实以源码、提交和已入仓记录为准（对齐文件见
[multiwriter-five-track-status-20261209.md](multiwriter-five-track-status-20261209.md)）。

## 一、复核结论

### 1. HashiCorp 生产切换

已真实成立：engine identity/FSM/mTLS/peer pin、三进程选主、leader SIGKILL、旧 writer
拒绝、成员重启追平、静态成员集不一致拒绝、started-target 拒绝、真实源
capture→conversion→seed→serving，均为同宿主进程证据。

还缺的是**一个可复用的删除围栏**，而不是再现有证据。当前唯一的生产门禁在
`cmd/server/meta_raft.go:80`：`--maintenance-gc=true` 直接拒绝启动；`cmd/server/namespaces.go:448`
的 `Freeze` 仍是 `services.Files.Quiesce`，只在执行 GC 的进程内生效。于是：

- 分区中另一个仍持旧 activation 的 Meta 无法被证明停止发布；
- `server maintain gc` 在不加 flag 时按设计返回 403，加了 flag 又启动失败；
- direct/session 的在线孤儿清理与 24h retention 因此都卡在同一个门禁上。

结论：GC 不是“补一个测试”，而是需要一条**复制日志内、所有成员可见、快照可恢复**
的删除围栏。设计见第二节。

### 2. started-rollback 真实生命周期

同宿主完整生命周期、多成员、部分 stopped marker、coordinator 多次 SIGKILL、legacy
rollback 产品 CLI 拒绝都已闭合。缺的是**外部 supervisor 驱动的 operator drain**：
quiesce → backend drain → 停止受理 → 可停止证明。fixture 自己停进程不能替代。

### 3. 写路径性能

归因已明确（`88730398`）：scalar 每文件约 3.06 proposal / 5.06 命令 / 8.06 Authority
Tx / 6.06 Raft Tx，约 70 files/s；K=8 约 0.38 / 2.38 / 2.76，约 190 files/s。批次把
proposal 摊薄约 8 倍，但 Authority 的 journal 与 `DomainApplied` 按命令持久化，只摊薄
约 2.9 倍。可动的杠杆按风险排序：

1. scalar 的 create+lease 与 begin+prepare 融合成一条有序范围（省 1 proposal / 2 命令）；
2. 跨 writer 的 proposal group commit（每个 caller 仍等待自己的 entry 提交并 Apply）；
3. 任何“一个 bbolt Tx 写多条 applied”都必须先给出 committed/Pending 崩溃前缀证明。

### 4. RAID/EC 在线故障

八布局、partial part/record、sidecar v2、显式不可用成员重建、rebuild 窗口并发降级读、
成员在 rebuild 中丢失后可恢复、rebuild SIGKILL 后续跑都已闭合。剩下的都不是代码能单独
闭合的：物理盘 EIO/短写/撕裂写/热插拔、长稳态重建吞吐、degraded write 产品语义。
在拿到可牺牲设备前，只能继续做引擎边界注入并明确标注，不能称物理资格。

### 5. direct/session 门禁

真实 publish-before-commit + SIGKILL × veth 换主 × 旧 session/handle/lease 拒绝 ×
同范围新 fence 已闭合。剩余就是第 1 条的在线 GC；没有删除围栏就不能安全清理
已发布但未提交的孤儿对象。

## 二、删除围栏（replicated deletion fence）设计

### 现状事实

- `fs/replica/engine.go:82` 在 `Authority.Transact` 的 prepare 内调用
  `meta.CommitAdmission`，而 prepare 与 proposal 在同一把 Authority gate 内执行。
  也就是说 mapping commit、create-with-lease、placement index 提交共享同一个顺序点。
- `cmd/server/meta_service_generation.go:47` 的 `Admit` 现在只比较本地 `Status`
  的 term/activation/incarnation/epoch；它看不到任何删除围栏。
- `fs/cluster/files/quiesce.go` 的 barrier 与 `QuiesceProof` 是进程内状态，不能作为
  跨成员 publication freeze 的证据。

### 不变量

- **F1 单一顺序点**：`begin(fence epoch)`、`end`、每一次 publish/commit 都是共识日志
  中的有序记录。围栏生效后提交的 publish 必须失败；围栏前的 publish 在围栏 `Apply`
  返回时已经 `Apply` 完成，因此后续 roots capture 必然看到它。
- **F2 所有成员可见**：围栏状态来自 `Apply`，不是本地 mutex/TTL；持旧 activation 的
  节点无法发布，因为 `Admit` 已在 generation 检查中失败。
- **F3 快照可恢复**：围栏必须进入 Authority 快照镜像并带版本；否则压实可能吞掉
  begin 记录，令新 leader 在旧 sweep 仍运行时接受写入。
- **F4 失败即拒绝**：围栏记录损坏、版本未知、begin 无对应 end 而不在 GC 活动中时，
  `Admit` 一律返回 `EBUSY`，不得降级为放行。
- **F5 崩溃不封锁集群**：leader 在 GC 中崩溃后，新 leader 不得让围栏永久生效。
  GC 的围栏记录携带 owner/activation 与显式 `end`；恢复路径要么由新 activation 在
  确认没有 sweep 进程后清除，要么要求 operator 显式 clear。该选择必须在实现时写死并
  有崩溃测试，不能用过期时间自动放行。

### 工作包

**W1 Authority 控制记录与持久状态**

- 新命令格式 `compactfs-authority-deletion-fence` v1：`begin`（新 epoch、ID、
  min-age、owner activation）与 `end`（匹配 ID/epoch）。
- 独立 bucket 持久化，`Authority.Status()` 增加只读 `DeletionFence`（epoch、ID、
  active）；`Apply` 在 weighted 与 HashiCorp FSM 两条路径都走同一解码/校验函数。
- 测试：格式/版本/未知字段拒绝；重复 begin 同 ID 幂等、不同 ID 冲突；end 必须匹配；
  真实 bbolt 重启后状态保持；两条 FSM dispatch 的 replay 等价。

**W2 快照版本**

- `CPFSAIM1` 升 v4、`CPFSAUS1` 升 v5（仅当围栏存在时），v1–v3/v1–v4 仍可读；
  校验“带围栏字段必须升高版本”，canonical 重编码要求一致。
- 测试：带/不带围栏的 round-trip、旧版本读取、缺字段拒绝、快照恢复后 `Admit` 仍拒绝。

**W3 提交点门禁**

- `metaServiceGeneration.Admit` 在原有 generation 检查后校验：
  围栏 active ⇒ `EBUSY`；并校验调用方 pin 的围栏 epoch 与当前一致（若引入 pin）。
- 覆盖 direct publish、create-with-lease、placement index 提交三条路径的负向测试：
  围栏后提交必须失败且不留半提交状态。

**W4 GC 接线与启用**

- `cmd/server/namespaces.go` 的 `Freeze` 改为“先 begin 复制围栏，再本地 Quiesce，
  sweep，最后 end”；失败路径保证 end 或显式可恢复状态。
- 删除 `cmd/server/meta_raft.go:80` 的启动拒绝；`server maintain gc` 在围栏可用后
  才允许。更新 netns 测试中“Meta 因缺围栏退出”的断言为真实围栏路径。
- 真实三进程：leader 围栏中分区 → 另一 Meta 无法提交 → 旧 leader 恢复后围栏状态
  一致 → sweep 结束 end → 写入恢复。

**W5 在线孤儿清理复验**

- 复用 `9408b895` 的 publish-before-commit + 换主时间线：围栏下清理孤儿 RF3
  object/descriptor，证明不删除已提交映射；24h grace 只做参数化隔离测试。

## 三、其余工作包

**W6 operator drain 产品化**

- `server drain`：quiesce → 等 backend 排空 → 停止受理 → 写出可停止证明（含
  generation/epoch/最后一次 drain 的摘要）；外部 supervisor 据此停进程。
- 真实三进程 + 外部停进程的测试；fixture 自有 stop 不算。

**W7 写路径融合**

- 第一步只做 scalar create+lease 与 begin+prepare 的同一有序范围；证明 descriptor/plan
  不依赖已 Applied 的 namespace，失败时回退旧路径。
- 第二步跨 writer group commit；每个 caller 的确认边界不变。
- 每步保持 proposal/Tx 归因可复测，禁止用延迟 ack 换数字。

**W8 动态成员**

- 计划内 add/remove voter + mTLS pin/manifest 同步 + 目标集校验的真实进程测试；
  在此之前不做“只拒绝集合不一致”之外的承诺。

## 四、外部阻塞（不可用模拟冒充）

跨物理机、物理掉电、物理 RAID/EC 故障、生产 24h retention、正式性能资格，均需外部
环境；文档与验收矩阵继续标 OPEN。

## 五、建议提交顺序

1. W1 + W2（围栏控制记录 + 快照版本），仍不打开 `--maintenance-gc`；
2. W3（提交点门禁）；
3. W4 + W5（接线、启用、真实换主下 GC）；
4. W6（operator drain）；
5. W7（写路径融合 / group commit）；
6. W8（动态成员）。

