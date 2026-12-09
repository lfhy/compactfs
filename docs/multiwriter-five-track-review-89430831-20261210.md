# Multi-Writer 五条线复审与执行计划（HEAD `89430831`，2026-12-10）

本记录在干净工作树、`HEAD=89430831` 上复审用户点名的五条线，只依据当前源码、
`go.mod`、git 历史与已记录的实测，不新增生产资格。上一版计划
[`4a14a4f3`](multiwriter-five-track-review-4a14a4f3-20261210.md) 中“started-rollback
后回到原始 weighted 源”这一表述与当前事实不符：原 weighted source 在迁移后保持
fenced/stopped，target 在 `closed` 之后仍可继续写入；没有 reverse migration/merge
时直接启动旧源会丢失 target post-cut 写。本记录明确废止该表述。

同宿主 loopback、netns/veth、SIGKILL、dm EIO 或缩短 TTL 的结果都不等于跨物理机、
物理掉电、24h 保留或正式性能资格。

## 1. 当前已闭合（scoped，不重复做）

- **HashiCorp Authority**：engine identity、FSM hooks、mTLS transport、成员
  plan/AddVoter/RemoveServer、审批、审计、证书轮换、snapshot/restore 与真实
  三/四 Meta + 三 RF3 Data 多进程选主、leader SIGKILL、换主旧 token 拒绝均已
  scoped PASS。生产默认仍是 weighted。
- **started-rollback**：真实四成员 migrated AddVoter、冷重启、两次 coordinator
  SIGKILL、四份 control copy、control-only 选主、target stop/proof、quarantine、
  exact End `closed`、target 重启、fence clear 与 post-closed 读写均已 PASS。
  原 weighted source Authority 被证明逐字节不变、fence cut 不变，并被有意保留
  stopped/fenced。见
  [started-rollback-weighted-source-stability-20261210.md](started-rollback-weighted-source-stability-20261210.md)。
- **写路径**：10k×4 KiB c8 约 77.5–78.9 s、126–129 files/s；leader profile 将
  wall 归因到每个 whole-file 的四个 Authority/Raft 有序持久边界，而不是固定
  轮询、`lockContext` 或单一 mutex。legacy-direct 文件锁外移与 file pin 候选均
  实现、测试、同 ELF A/B 后因 wall/p99 或协议降级完全回退。
- **RAID/EC**：八种布局（raid1/5/6/10/50/60、ec k4m2、raid0 负例）、真实
  loop+dm+ext4 双设备 EIO、重建期持续写入、short-source/partial ENOSPC
  fail-closed、清障后同 sidecar 收敛与逐字节读回均 PASS。
- **direct/session**：supervisor fence/provision 换主、客户端重认证、旧
  handle/plan `ESTALE`、旧 orphan 关闭且不入 placement、fresh 写读回、replicated
  deletion fence 与在线 GC orphan sweep 均 PASS。
- **网络隔离**：同宿主 netns/veth/iptables 按 Raft 端口 DROP，覆盖单/双 follower
  隔离、孤立 leader 拒绝写、旧 leader 换主后 stale session/fence 拒绝、恢复后
  last=committed=applied 精确收敛。

## 2. 仍缺的、可代码推进的缺口

### 2.1 HashiCorp 生产切换与 started-rollback 收尾（P0）

缺的不是又一轮 started-rollback，而是**迁移后状态的所有权交接**。当前有两条
互斥路径，必须显式选一条实现并 fail closed：

1. **Reverse migration（推荐，能保留 post-cut 写）**：把已 serving 的 HashiCorp
   target 在稳定 cut 上离线转换为新的 weighted Authority 状态，复制 target 的
   native DB（namespace/placement/writerlease）与 Data 对象，生成新的 weighted
   Raft 组并成功读回 target 写入的文件。旧 weighted source 只作为审计来源，永不
   被隐式恢复或覆盖。需要：
   - 版本化 reverse manifest：source target digest、target engine/cut/head hash、
     domain watermarks、native DB 摘要、目标成员身份、转换时间与算法版本；
   - 源 target 必须 stopped、stable、无 pending，控制 bucket 与 migration fence
     的字节/摘要被记录后在同一副本中显式退役；
   - 新 weighted genesis 必须从 target journal 完整重建，native DB 必须与
     `DomainApplied` 同一 cut，启动后逐字节读回 target post-cut 文件；
   - prepare/rollback 的 no-replace、quarantine 与重复执行语义；
   - 真实多进程、两次 coordinator SIGKILL、target 写后转换、断点恢复。
2. **Zero-post-cut-write operator resume（仅限无写场景）**：如果 target 在 cut
   之后没有任何用户数据写入，并且 target 初始化写入可被完整枚举与证明等价，
   才允许清 source fence 并重启旧 weighted。它不能覆盖 target 已写场景，必须
   fail closed；不得作为默认或 reverse migration 的替代。

两者都必须通过前置审计；不得用“清 fence”、覆盖 target、TTL 或进程内状态冒充。
生产默认切换只有在 reverse（或显式 zero-write resume）真实跑通后才允许，并且
跨机/掉电仍保留 OPEN。

### 2.2 写路径性能（P1）

事实：生产注册已覆盖 fused whole-file 的
`create_data_with_lease_begin_prepare` 与 `publish_commit_close`；唯一内容
fixture 已断言 baseline 4 / deferred 2 次 Authority bbolt 事务。O1 deferred
journal 的真实 SIGKILL 冷重放与同 ELF A/B 仅约 1.17% wall 中位改善，保持默认
关闭。剩余工作不是继续调锁：

1. 对生产 10k c8 采集 block/off-CPU 与阶段等待，区分 Raft quorum 往返、leader
   bbolt fdatasync、RF3 Data `File.Sync` 与 native bss Sync 的占比；
2. 只有证据指向同一可合并的持久边界时，才设计跨 range/caller 的融合/批量；
   必须带 committed/Pending crash-prefix、冷重放、同 ELF 两轮交替 A/B；
3. 任何候选不得关闭 Sync、RF3、Lease/Fencing 或 CAS；负收益完整回退并记录。

### 2.3 RAID/EC 在线故障（P2）

缺：一次组合门禁——真实 serving 进程仍在持续写时，同时发生成员 EIO/ENOSPC、
重建启动、重建中继续写、清障后同一 sidecar 收敛；以及有界（2–4 h）重建期
稳态与累计回收账本。物理热插拔、撕裂写、控制器缓存掉电、24h 和正式性能仍是
外部 OPEN。不得用测试注入替代物理故障。

### 2.4 direct/session 门禁（P3）

缺：有界 2–4 h 的重连/租约抖动与回收边界，在真实三 Meta + 三 RF3 Data 上循环
reconnect/leader change，断言旧 handle/plan 永不复活、orphan 不入 placement、
累计回收无泄漏。24h 与跨机仍 OPEN。

### 2.5 网络与多数派（P4）

缺：分区期间成员变更（隔离 voter 时 plan/AddVoter/RemoveServer 必须 fail closed
或按 quorum 正确拒绝）、长/部分分区与跨机。现有 netns 只覆盖单/双 follower
DROP 与恢复收敛。

## 3. 执行顺序

| 顺序 | 项目 | 本步验收 | 明确不宣称 |
| --- | --- | --- | --- |
| P0-a | reverse migration 稳定 cut 审计 + 版本化 manifest（R0/R1） | 真实 target DB；source 不变、target 不变、摘要可重算；错误/pending/fence 漂移 fail closed | 跨机、掉电、生产默认 |
| P0-b | offline HashiCorp→weighted genesis 转换（R1） | target journal 完整重建；native DB 与 cut 对齐；新 weighted 读回 target post-cut 文件 | 真实 serving、性能 |
| P0-c | product CLI prepare/rollback + 真实多进程转换/读回（R2/R3） | 两次 SIGKILL、no-replace、quarantine、逐字节读回、0 失败 | 跨机、掉电 |
| P0-d | started-rollback → reverse → weighted 单一组合（R4） | 真实产品 ELF、cut/fence/control 断言、pre/post-cut 读回 | 默认切换、24h |
| P1 | 10k c8 block/off-CPU 归因 | 单 ELF、两轮；定位最大等待项 | 正式性能 |
| P1 | 单一协议级合并候选 | crash-prefix + 冷重放 + 同 ELF A/B | 吞吐承诺 |
| P2 | RAID/EC 组合在线故障与重建期写 | fail-closed、无可见 commit、清障收敛 | 物理故障、24h |
| P3 | 有界 reconnect/lease churn | 2–4 h、无孤儿/无复活、回收账本 | 24h、跨机 |
| P4 | 分区期间成员变更 | quorum 拒绝/恢复后 catch-up | 跨机、长分区 |

每一步独立 commit；提交前 gofmt、受影响包、`go test ./...`、`go vet ./...`、
纯 Go trimpath build。测试与数据只落在 disk2/disk4 隔离目录。

## 4. 外部阻塞（不得用模拟冒充）

- 跨物理机网络与跨机 quorum。
- 物理掉电、真实块设备热插拔/撕裂写/缓存掉电。
- 生产 Kubernetes/operator、HSM/KMS、远程防篡改审计。
- 24h 保留与正式性能资格。
- `/data1` 活负载：不停服、不清理；本轮不触碰。

## 5. 结论

五条线的 scoped 机制已较完整，真正阻塞 HashiCorp 生产切换的是**迁移后状态
不能无损回到 weighted**。下一步先实现 reverse migration 的稳定 cut 审计与
版本化 manifest，再做 offline genesis 转换与真实进程读回；在此之前不得把
“清 source fence”写成恢复方案，也不得宣称生产默认切换完成。

