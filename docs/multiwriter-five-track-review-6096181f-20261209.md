# Multi-Writer 五线复核（HEAD 6096181f，2026-12-09）

本文只复核现状和排序，不新增 PASS。事实依据是 `git log`、源码、测试、验收矩阵
和交接笔记。

基线：HEAD `6096181f`，工作树干净；另一个 worktree
`/root/compactfs-authority-engine2` 仍不参与，不 cherry-pick。

## 1. 自 4fb98462 以来的新增闭合

1. 真实三进程 seeded HashiCorp target 的成员重启/重入与静态成员集减少启动拒绝。
2. 同一 started 三成员目标的产品 CLI root-set rollback 负向：在 quarantine 前失败，
   durable Authority/Raft 状态逐字节不变。
3. 整文件写路径持久事务归因：Raft 约 7.9x 摊薄，Authority 约 2.9x，placement
   完全没有摊薄。

## 2. 五线剩余缺口

### 2.1 HashiCorp Authority 生产切换

已闭合同宿主真实进程链：capture→conversion→receipt→seed→first-start→activation→
serving→pre/post cut→leader SIGKILL→旧 writer 拒绝→重启追平；以及成员重启/重入和
减少静态成员启动的 fail-closed 预检。

仍 OPEN：

- 生产 supervisor/operator drain，而不是 fixture 自有进程停止；
- 动态成员变更/真实 removal API；
- 跨物理机、物理掉电、长稳态与正式性能。

### 2.2 started-rollback 真实生命周期

已闭合 prepare→owner_drained→target-stop→proof→control copies→control-only→
quarantine→End→closed，部分 marker/协调者崩溃，legacy 与产品 CLI 的 started
三成员拒绝。

仍 OPEN：

- 成员重启后的 rollback/End 语义；
- >3 成员的多次故障；
- 生产 drain、跨机和掉电。

### 2.3 写路径性能

新归因（同宿主三 voter 真实 bbolt）：

| lane | ns/file | files/s | Authority Tx/file | Raft Tx/file | placement Tx/file |
| --- | ---: | ---: | ---: | ---: | ---: |
| scalar 中位 | 13.95 ms | 71.51 | 8.031 | 6.031 | 1.031 |
| K=8 中位 | 5.01 ms | 199.4 | 2.758 | 0.762 | 1.004 |

Raft 已基本摊薄，Authority 仍有约 22 个事务/8 文件组，placement 仍约每个文件一个。
瓶颈是每文件 begin/prepare 计划，而不是最后的 placement+namespace range。若继续
优化，必须先设计批量 prepare 协议，保持 lease/CAS、崩溃和确认边界不变。

仍 OPEN：批量 prepare 设计、8/32 writer 端到端归因、产品多进程/跨机、正式性能。

### 2.4 RAID/EC 在线故障

已闭合：真实 Local 在线替换、后台 rebuild、重建期写入、成员再失、partial part/
record EIO、并发降级读。默认 degraded write 仍拒绝。

仍 OPEN：EC(k=4,m=2) 在一个成员不可读时的 tolerant rebuild；显式
operator-declared unavailable member、pending repair 持久化和恢复收敛；物理 EIO/
热插拔/torn write、跨机和掉电。

### 2.5 direct/session 门禁

已闭合：真实换主后旧 session/handle `EBADF`、publish-before-commit 子进程崩溃
→replacement instance→真实 GC、三成员 orphan sweep。

仍 OPEN：一条组合时间线——真实三 Meta Raft 换主 × publish-before-commit 崩溃 ×
受控测试 TTL × 真实 `Store.GC`；生产 24h retention、跨机和掉电。

## 3. 执行顺序

1. **RAID/EC rebuild sidecar v2 格式与兼容**：只引入显式 unavailable member 和
   pending repair 字段，保留 v1 读取、迁移/拒绝测试；不改 degraded write。
2. **EC tolerant rebuild 实现与回归**：读 record 只跳过声明成员，写只落到可用成员，
   pending repair 持久化，恢复后用同一状态收敛；其他 EIO 继续 fail closed。
3. **direct/session 组合时间线**：优先复用现有真实三 Meta fixture；如果短 TTL 需要
   产品进程测试钩子，先做独立提交，不改变生产默认值。
4. **批量 prepare 协议设计/实现**：基于归因数据，只有在不削弱 lease/CAS 和确认边界
   时才改写路径；否则记录为不采纳。
5. **生产 drain、跨机、掉电、24h retention、正式性能**：外部阻塞，另写运维证据清单。

排序理由：sidecar 是格式变更，必须先版本化并单独验证；tolerant rebuild 风险最高，
不能和写路径协议混在一起；direct/session 组合需要产品进程 TTL 钩子；批量 prepare
是性能优化中风险最大的部分，应最后做。

## 4. 验证口径

每个提交：gofmt、受影响包、`go test ./...`、`go vet ./...`、纯 Go build；并发/生命
周期改动加 focused race。真实多进程数据只写 disk2/disk4 隔离目录；不碰 /data1，
不停活负载。

## 5. 不可伪造边界

loopback/netns/veth/iptables 是真实内核网络但不是跨物理机；子进程故障注入、dm-error
和缩短 TTL 不是物理掉电/热插拔/生产 24h 保留期。正式性能需要独立审计、绑定 commit
和二进制、多次重复。
