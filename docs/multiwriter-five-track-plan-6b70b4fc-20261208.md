# Multi-Writer 五条重点线复核与推进计划（2026-12-08，HEAD `6b70b4fc`）

本文只做状态复核与排序，不新增 PASS。事实以当前源码、验收矩阵、交接笔记和
本轮实跑为准；同宿主 loopback/真实进程证据都不等于跨物理机、掉电或正式性能。

## 0. 当前 HEAD 与刚闭合的一步

- HEAD `6b70b4fc test(migration): start a held HashiCorp target from real capture`。
- 真实三 weighted Meta + 三 RF3 Data 的 capture/receipt 已能物化并启动三成员
  held HashiCorp target：root set/seed、first-start restore sidecar+bundle、
  activation/serving hold、三份 native root，真实 `compactfs meta` +
  `hashicorp-raft` + mTLS/peer pin，leader term 2，held 时业务 RPC 与 health 均不服务。
  PASS 7.68s，`/srv/compactfs-xfs/disk2/mw-target-zSKpmN7W/meta-source-capture-2165613825`。
- 尚未 activation/release，未起 target Data，因此不可服务；不构成生产切换完成。

## 1. HashiCorp Authority 生产切换

已闭合（同宿主、真实进程）：engine 打开/mTLS/静态成员/目标 manifest 身份门槛；
三 Meta 与 Auth 的 netns/veth/iptables 多数派丢失、旧 leader 隔离、替代选主、
重启追赶；离线 conversion receipt、seed、first-start restore、held target 启动。

仍缺：

1. 在本 held target 上执行 activation transition → activation complete → release，
   启动三 target Data，做 pre-cut namespace 读回与 post-cut 写入。
2. 单 leader 下 SIGKILL leader，断言替代 leader、旧 writer 拒绝、恢复后收敛。
3. 真实 serving weighted source 的 operator drain；当前 source 是测试装配的真实进程，
   不是生产 supervisor 停止路径。
4. 多成员离线 `migration-authority prepare/rollback` 完整演练与回滚边界。
5. 跨物理机、物理掉电、正式性能：外部阻塞，保持 OPEN。

## 2. started-rollback 真实生命周期

已闭合（scoped）：product ELF 驱动的九步 rollout（prepared→fencing→starting→
target_confirming→release_pending→serving）8.76s；started-rollback 全生命周期
（target stop/proof、whole-root control copies、三 control-only 进程、quarantine、
control-bound End 到 closed）11.67s；SIGKILL 后 marker/checkpoint 恢复与精确 token
缺失恢复均有回归。

仍缺：把该生命周期绑定到本计划的真实 conversion receipt/target（当前是独立 fixture）；
Drain 仍是显式测试 fixture；End 之后的完整产品 serving 与多故障组合；跨机/掉电。

## 3. 写路径性能

已有实测：direct 4 KiB 写内存 RF3 约 2.47–2.49 ms/op（控制面 CPU 证据）；同 fixture
换真实磁盘 Data 后约 3.16 ms/op，三副本 fsync 仅增约 0.68 ms。每次 direct commit
至少三次 `ExternalVersion`；CPU profile 中 JSON 编码 cum ~16.6%、GC ~15%、
`ExternalVersion` cum ~9.6%；B/op ~982 KB、allocs ~2.4k。bbolt 实测 40 次写对应
`meta.db` 95 次、`index.db` 78 次 `fdatasync`，当前 `Update` 已按短窗口合并，
没有可删除的冗余每写提交。

推进顺序：

1. 继续降低每提交临时对象：先做不改变 version 字节的 `ExternalVersion` 复用/快照
   去重，配对 A/B 证明中位下降且版本串逐字节一致。
2. 分段归因 namespace mapping 的确认路径额外提交/编码；只有证明不改变
   “确认即持久”边界才合入。
3. group commit 只在真实磁盘 Data + 多 writer 下评估；不得关 Sync、不得弱化 RF3。
4. 正式跨机/掉电性能保持 OPEN；现有结果只能标 same-host control-plane。

## 4. RAID/EC 在线故障与重建写入

已闭合（scoped）：raid1/5/6/10/50/60/ec 的 online/quiesced 成员目录替换门禁；
替换成员写入 fail-closed 且不发布 record；不选中条纹继续写；旧对象降级读；
前台 `Repair` 重建 superblock/分片后同写成功；后台 rebuild SIGKILL 的 owner marker
恢复；RAID5 真实 TOML 后台重建。

仍缺：物理热插拔/真实 IO 错误（EIO、短写、torn write）；后台 rebuild 期间的
持续写入吞吐/正确性矩阵；degraded write（缺一个成员仍确认）是否允许及其持久边界；
reshape；跨机与掉电。

推进顺序：先做 fault-injecting backend（只对本测试成员返回 EIO/短写）验证写入
fail-closed 与重建后恢复；再评估 degraded write 的产品语义，默认保持拒绝。

## 5. direct/session 门禁

已闭合（scoped）：leader 替换后旧 session/handle 的 begin/commit/publish_commit
全部 `EBADF`，旧 close 幂等且零 durable lease；真实 GC 清理 published-but-uncommitted
orphan（placement TTL + ProtectionTTL、三成员物理删除）；orphan index-only 回收。

仍缺：崩溃 × leader-change 组合下的 orphan 物理清理（进程在 publish 后、commit 前
被杀，再换 leader）；生产 24h retention 演练；跨机与掉电。

推进顺序：用真实三进程 + SIGKILL 在 publish 后/commit 前，重启并换 leader，
验证 lease 过期后 GC 删除全部副本且已提交映射不受影响。

## 6. 执行顺序（一个独立 commit 一步）

1. 真实 captured target：activation transition / complete / release，三 Data，
   pre-cut namespace 读回，post-cut 写入。← 当前进行
2. 同 target 的 leader SIGKILL、替代选主、旧 writer 拒绝、恢复收敛。
3. started-rollback 绑定真实 receipt/target；补 crash-at-commit 与 End 后 serving。
4. 写路径 `ExternalVersion` 复用 A/B；再做 mapping commit 归因。
5. RAID/EC EIO fault injection + rebuild 窗口持续写；degraded write 语义评估。
6. direct/session 崩溃×leader-change orphan sweep。
7. 汇总验收矩阵；跨机/掉电/正式性能继续标 OPEN 与外部阻塞。

## 7. 明确不作为完成依据

- 单机 loopback 多进程、测试 helper 启停、显式 fixture drain；
- 进程内 fake transport、无真实盘 fsync 的内存后端性能；
- 任何关闭 Sync、放宽 fence、删测试或改写证据换来的 PASS。

