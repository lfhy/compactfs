# Multi-Writer 五条主线复核（HEAD 0bf69649，2026-12-08）

事实源：`0bf69649` 源码、最近 30 个提交、`docs/multiwriter-acceptance-matrix.md`、
`.agents/note/{CURRENT,NEXT,ISSUES}.md` 与本次实跑。本文只复核差距和顺序，不新增
PASS；同宿主 loopback/netns/iptables、前台 Repair 和 producer-only 结果仍不能冒充
跨机、掉电或正式性能。

## 1. HashiCorp Authority 生产切换

已闭合（同宿主、真实进程）：

- `--consensus-engine=hashicorp-raft` 的 mTLS、静态成员、target manifest 身份校验
  已接入真实 `server meta`；engine ownership 换引擎必须走 migration manifest。
- 真实产品 ELF 三 weighted Meta + 三 RF3 Data：写 pre-cut 文件、SIGTERM operator
  drain、逐成员离线 `migration-authority prepare|rollback`、重复 rollback fail
  closed、源 `authority.db` 不变、原根重启读回 pre-cut 文件。
- 已启动 HashiCorp 目标拒绝 rollback（`ErrMigrationMismatch`，quarantine 不创建）。
- 真实三进程 HashiCorp Meta/Auth 的 netns/veth/iptables 多数派丢失、旧 leader
  隔离、替代选主、stale writer 拒绝与重连收敛。
- 真实产品 ELF 的 Meta first-start→HashiCorp serving、activation、
  release_pending 与 started-rollback 完整同宿主链路。

真实缺口：

1. 真实产品 weighted source 的 `capture-source` 产物尚未交给离线 native/authority
   plan、target seed/restore 和真实三进程 HashiCorp 消费；当前 weighted offline
   drill 的 plan 来自导出 planner，first-start 的 source 来自进程内 fixture。
2. 生产 supervisor/operator drain 仍未替换显式 fixture quiesce。
3. 跨物理机、物理掉电、正式性能是外部阻塞，保持 OPEN。

下一步（A3）：在 `cmd/server` 新建 opt-in 测试：真实三 weighted Meta/Data 写入后
用产品 CLI `migration-fence capture-source`，停止源，离线规划 native+authority，
重启源安装精确 fence，走现有 target-manifest/root-set/seed/restore 链，启动三
`server meta --consensus-engine=hashicorp-raft` 与三 Data，验证唯一 leader、读回
pre-cut、写新文件、SIGKILL leader、replacement 与旧 writer 拒绝。仍只算同宿主。

## 2. started-rollback 真实生命周期

已闭合（同宿主）：真实产品 ELF 从 prepare→owner_drained→三 target-stop RPC→
target proof→whole-root control copies→三 `--authority-control-only` 选主→
proof-bound/control-bound quarantine→End→`closed`，PASS 11.67s。控制副本 manifest
为 v2（完整 Authority root）；target-proof inventory 与 durable intent 同 digest；
restart/End、token-absent 崩溃恢复、rollback-after-start 负向均有真实回归。

真实缺口：生产 operator drain（当前显式 fixture quiesce）、跨机、掉电、超过三成员
的多故障/脑裂演练、正式性能。功能链本身已闭合；下一步是把 stop 换成真实
supervisor 停止并保留同一 inventory/proof 绑定，不要用 loopback 结果代替跨机。

## 3. 写路径性能

已闭合：

- 跨设备 `ImportFile` 跳过注定被复制的 staging sync：4 KiB/RF3 matched A/B
  4.229→3.704 ms/op（-12.4%），fsync 878→751，未关闭 Sync。
- direct commit 复用 owned snapshot image 证明版本相同：fallback lane 中位 -8.49%，
  B/op -18%；窗口 CAS 保留独立谓词（真实测试抓到过早期错误）。
- bbolt 归因：40 次 4 KiB direct 写中 `meta.db` 95 次、`index.db` 78 次
  `fdatasync`，每次 bbolt 提交两次；`Update` 已把短窗口内独立调用者合并进一个
  事务，不存在可直接删除的整次提交；meta/index 是两个持久化单元。
- `syncfs` 候选 +25.3% 已撤回，不要重复。

真实缺口：matched 1/8/32 writers 的 group-commit 比例、meta 多出的约 0.19
提交/写、每 chunk 独立 descriptor、JSON/GC/`ExternalVersion` 的剩余 CPU 份额；
prepared/batch lane A/B 仍卡在需要 replica-engine fixture。

下一步：先做 1/8/32 同窗口矩阵，证明并发下 bbolt 合并是否随 writer 数增长；只有
测得明确串行化才改 bbolt 批窗口，任何改动保持 Sync、RF3、lease 和确认边界。

## 4. RAID/EC 在线故障

已闭合（同宿主）：

- dm-error 真实成员 IO 错误：raid1/5/6/10/50/60/ec fail-closed 写、降级读、
  独立条纹、恢复/Repair/重开。
- 在线成员目录替换/清空：superblock 消失、选中写入 fail closed、旧对象降级读、
  前台 Repair 重建、逐成员分片校验。
- 重建窗口写入门禁：七种布局，空成员期间独立条纹继续写。
- 本轮新增在线后台重建：外部 v1 状态、可达成员 key 并集、原 per-object
  `Repair`、游标续跑、RAID0 拒绝、真实 RAID5 CLI 与 serving storage 同时打开。
  见 [记录](array-background-rebuild-20261208.md)。

真实缺口：重建中 SIGKILL、物理热插拔、torn write、重建期间成员再次掉线、部分
分片已上传后的回滚、降级写（当前一律 fail closed）、跨机/掉电。

下一步：为每个 key 已 fsync 游标的边界补真实子进程 SIGKILL；再把重建接到
Data/Meta 维护触发或部署 supervisor，仍不得引入全局锁或绕过 per-object owner marker。

## 5. direct/session 门禁

已闭合（同宿主）：

- 门禁台账：session/handle/read-pin/pending begin/writeEpoch 是进程内授权视图；
  跨 leader 安全由 durable writer lease、service generation +
  `DirectCommitAdmission`、FenceAll 和未知 session 拒绝提供。
- 真实换主（veth 19.37s、iptables 7.86s）后旧 session/handle 的 `direct.begin`、
  `direct.commit`、`direct.publish_commit` 全 `EBADF`；旧 `session.close` 幂等、
  mapping 不变、durable lease=0；新 open 得到新 handle。
- 孤儿 placement index 经真实 `Store.GC` 回收；published-but-uncommitted RF3
  对象在 lease drop + 两个 TTL 过期后由真实 GC 在三成员各删一份，
  `RemovedPlacements=1`、`Deleted=3`，live 对象与 mapping 保留。

真实缺口：崩溃/换主与物理 orphan sweep 的组合、生产 24h retention 演练、跨机、
掉电。下一步把旧 session 拒绝用例与 orphan GC 放进同一真实换主时间线，并保留
“保护期内/成员不可达/清单不一致/引用复活”负向。

## 6. 执行顺序

1. HashiCorp A3：真实产品 weighted capture→fence→plan→seed/restore→三进程
   HashiCorp 消费（最大功能缺口，优先）。
2. RAID/EC 重建 SIGKILL + 维护触发接线（本轮状态机之后最直接的可靠性缺口）。
3. direct/session 换主×orphan 组合 + 24h retention 演练。
4. 写路径 1/8/32 matched 矩阵，再决定是否动 bbolt 批窗口。
5. 跨机、掉电、正式性能：外部阻塞，记录而不模拟。

