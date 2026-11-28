# HashiCorp read admission: retain the committed Barrier

2026-11-28，parent `43d25de`。本步只移除 HashiCorp 三条读准入路径中，紧邻真正
`ReadBarrier` 之前的 `VerifyLeader`。每次操作仍追加新的 durable `LogBarrier`、等待
多数派提交及真实 FSM future 完成。没有吞吐 A/B，本步不授端到端性能资格。
默认 weighted 路径不受影响；[8cd3639 正式对比](old-singlewriter-qualification-8cd3639.md)
的 10k 写入 107.676 vs 2211.629289 ops/s、20.5397 倍差距仍 OPEN。

## 实现与一致性边界

- [`hashicorpView`](../fs/cluster/authority/hashicorp_authority.go)：保留 Authority gate、
  migration fence/suspend/poison 检查、起始 leader/term、新 Barrier，以及既有
  `raftApplyMu` 内的最终同 leader/term/Active 复核与完整 Status callback。
  `Check` 仍复用该路径。
- 同文件 `hashicorpLeaderBarrier`：保留 gate/runtime/timeout 和实际 Barrier。
  它仍是内部 quorum/FSM 门禁，没有新增 client Active 或指定任期的公开契约。
- [`migrationFenceQuorumBarrier`](../fs/cluster/authority/migration_fence.go)：HashiCorp
  分支直接调用 Node Barrier。clear 时 Authority 本来就可能 fenced/suspended，不能改走
  会拒绝它的 Authority View。首次 install、native watermark、稳定 cut、同步持久 fence、
  matching clear、已有同一 durable fence 的幂等返回规则保持。

`utils/hashicorpraft.Node.ReadBarrier` 实际调用 HashiCorp Raft **v1.8.0** 的
`Barrier`：新的空 payload `LogBarrier` 经 leader 分配当前 term/index、`StoreLogs`，
由 voter match 多数推进 commit，再由 FIFO `runFSM` 完成 future。它同时提供新的
多数派确认和此前 FSM 工作的完成边界。`AppliedIndex` 只表示 dispatch 水位，不能替代
future 完成。`VerifyLeader` 使用 heartbeat/replication 通知，不能将其与本地索引检查
拼成该 Barrier 的替代品。具体依赖版本以 [go.mod](../go.mod) 为准。

写入、activation 和 snapshot 的 `VerifyLeader` 没有移除。没有新增锁、TTL、proof
缓存、公共分布式接口、CLI/TOML/storage option、依赖或 wire/WAL/snapshot/卷格式。
FUSE/Afero/NBD 仍经原 core/files/replica 接线，RF3、Lease/Fencing、native Apply/Sync
和成功确认边界保持。没有把本机 gate 或 apply 锁当作分布式多数派。

取消和失败的 engine WAL 副作用不保证与旧实现相同：新路径可能已入队空 Barrier，
caller 超时后它仍可能提交；这不消耗 Authority application sequence，也不能被描述成
“取消回滚”。错误来源/时序可能从 VerifyLeader 变为 Barrier 的入队、存储或关闭错误。
future 与取消同时就绪时仍是原 select 语义；本测试只证明在受控等待期间取消返回错误后
没有迟到 callback，不承诺任意取消瞬间都禁止成功 callback。

## 真实边界测试

新增 [`hashicorp_read_barrier_wait_test.go`](../fs/cluster/authority/hashicorp_read_barrier_wait_test.go)
使用真实持久 single-voter Raft 和 native bbolt，正常 activation 生命周期保持运行：

1. 原公共 Commit 已 quorum commit、native Apply 被暂停；取消 caller 后确认 Authority
   gate 已释放。新 View/LeaderBarrier 持有 gate、新日志 commit 已前进时，仍不能提前返回。
   新 caller 取消后返回错误、callback 为零；Close 必须 join 借用 native DB 的 Apply，
   release 后 native marker 才变为 1，之后仍没有晚 callback。
2. 合法 raw command 单独隔离公共 Commit 取消会清 activation 的策略，验证 View 在 native
   完成后成功、callback 恰好一次且取得完整 applied prefix。它只验证低层 FIFO，不声称是
   新公开写入 API。activation 可能也追加 Barrier，等待用例只核新增已观察区间，不硬编码
   该区间全部日志都唯一归属于被测读取。
3. 空闲已激活 View 恰好追加一个 payload-free Barrier，不改变 application cut；关闭真实
   native bbolt 后，callback 的 Sync 返回 closed-resource 错误并原样传播。它不代表
   fdatasync 故障注入或物理掉电。关闭 Raft 后以 `raftstore.OpenReadOnly` 校验真实日志类型。

首轮 normal 通过 0.860s；最终文件的 `-count=20` normal/race 分别通过
17.194s/18.664s。三个顶级测试，其中取消用例包含 view/leader 两个子例。
Authority 先停止并 join 共识/FSM 借用者；native DB 的关闭权仍归 fixture/caller。

新增 [`TestAuthorityHashiCorpNetNSReadAdmissionBeforeLeaseExpiry`](../fs/cluster/authority/hashicorp_netns_linux_test.go)
及同目录真实子进程 helper，使用三个 mTLS 进程、独占 bridge/veth/netns。
fixture 的 heartbeat/election 为 4s、leader lease 为 3s，probe deadline 为 200ms；
这些是测试专用参数，不修改产品默认值。每次 probe 都记录实际操作入口/出口的 Node 状态、
term/Active、回调数、fence 前后值和 context deadline 错误：

- 健康 check/view/leader-barrier 每次真实增加新日志、commit 覆盖，业务 cut 不变。
- 两 follower 的自有 veth down 后，check/view/leader-barrier/首次 install 均在
  node 仍为 Leader、同 term、Active true→true 的窗口拒绝。新日志增加但 commit 保持，
  读取 callback 为零，首次 install 不产生 fence。
- 恢复网络后 install 成功；再次隔离时同一 durable fence 的重复 install 按原契约成功，
  matching clear 在 node 仍为 Leader、Authority 已 inactive/suspended 时必须拒绝，
  durable fence 保持。恢复后 clear、重新 activation、新读取均成功。
- 旧 leader 隔离后早期读取拒绝；其余两节点选出更高 term leader、提交并读取，旧节点拒绝
  view，恢复后追赶。没有用等待 Active=false 代替本次早期多数派读门禁。

候选 normal/race 分别通过 14.830s/13.008s；后者 helper 本身也是实际 race test binary。
最初 normal-v1 编译发生在生产修改前，日志仍为 VerifyLeader 超时，只作 baseline/fixture
兼容证据，不能算候选资格。原日志保留。后续独立 cleanup cut 为 netns 0→0、原 7 host
links 保持，无新增资源；这只是两个观察 cut，不声称持续采样所有权。

## 反例、完整验证和来源

仅在 disk4 的 Go overlay 中移除 `hashicorpLeaderBarrier` 的真实 Barrier，新取消用例
`/leader` 按预期失败：`read returned before paused native Apply: <nil>`。
最初 overlay-v1 因 unused `r` 编译失败，不是边界证据；原件保留，v2 只修复该负控的编译。
另一 overlay 只移除 migration helper 的 Barrier，健康读取仍成功；丢失多数派时首次
install 错误返回成功并生成 fence，新 netns 断言精确失败。主树 Barrier 全程保留。

同一冻结 Go/module 输入的完整 QA 全部通过。以下时间是 QA driver 的 wall，包含
编译/启动/清理，不是性能基准：

| 门禁 | wall seconds |
| --- | ---: |
| 五个本步 Go 文件 gofmt，输出无变化 | 0.038 |
| authority/hashicorpraft/replica/cluster-auth/cmd-auth/cmd-server affected tests，`-count=1` | 48.192 |
| `CGO_ENABLED=0 GOWORK=off go test -count=1 ./...` | 69.381 |
| 上述六包 `CGO_ENABLED=1 GOWORK=off go test -race -count=1` | 62.482 |
| `CGO_ENABLED=0 GOWORK=off go vet ./...` | 1.575 |
| `CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .` | 4.159 |
| 实际产品 `CGO_ENABLED=1 GOWORK=off go build -race -trimpath` | 8.113 |
| Meta product netns normal | 16.884 |
| Auth service netns normal | 6.635 |
| Meta product netns，实际 race main ELF + race harness | 25.701 |
| Auth service netns，实际 race helper/harness | 8.206 |

Meta 门禁执行三个真实 Meta 产品进程与三 RF3 Data，覆盖 live follower 隔离、丢失多数派、
替代选主、旧 leader/state 恢复，以及 live plan 在期限内因新 fence 被拒绝且原正文/水位不变。
Auth 是另一个三个真实服务子进程的集群，使用 test executable 中的实际服务组装，覆盖相应
多数派、替代选主和恢复；没有把 Auth helper 当成 main ELF。normal/race 都是当前源码。
`qa.py` 固定精确命令/环境，所有 11 个 gate 前后完整输入 SHA 相同。

Go 版本 1.26.0，`GOMAXPROCS=4`，normal CGO=0、race CGO=1，全部 `GOWORK=off`。
本轮 main ELF 的 buildinfo 都是 parent `43d25de`、`vcs.modified=true`，必须结合完整
源码 manifest 识别候选，不能称 clean parent binary。产品 SHA-256：

```text
normal 218c5892f6c430d169792d0362cc445448666c617d40ae675eb5bbf1dedf429b
race   caa2be3954d0a4a3f807288c3ecc5402b3aa3445fd70aef9414f3d0b2dd86a09
```

两个 Meta gate 分别显式把上述 ELF 传给 `CPFS_META_RESTART_BINARY`；race buildinfo
另核 `-race=true`/CGO=1，避免只给 harness 加 race 却运行普通产品。
`qa-v1/network-before.json`/`network-after.json` 保留完整网络观察 cut；产品数据和原日志
按 KEEP 保留，cleanup 只关闭本次创建的进程/网络资源。

本步隔离根：

```text
/srv/compactfs-xfs/disk4/cpfs-hashi-read-admission-20261128.974jhdns/
```

所有临时数据使用 disk4（短 TMPDIR `/srv/compactfs-xfs/disk4/tv32`），没有写 /data1、
停止服务、清缓存或改变宿主 firewall/routes。网络隔离只操作测试自有 veth。
没有运行大数据集或新性能基准。

- `plan.json` 在生产修改前声明范围与证据；1412 个 Go/module 输入的 canonical SHA-256
  为 `6c7c7983552d9a836a6d7eb26a9090ba0b70898feb9c1d4dacb10fc041141e29`。
  source manifest 按排序后的 `path + NUL + file SHA256 + newline` 聚合。
- `review.json`/`review-addendum.json` 独立绑定两文件生产 diff、adapter/upstream 源码与
  取消/所有权边界；原静态结论明确仍需 runtime gates，不冒充测试结果。
- `fifo/`、`network/`、`negative/` 保留命令和原日志，network/negative 另有显式 exit/SHA
  元数据，QA 统一记录完整命令/环境/日志 SHA。首个 baseline 与负控编译失败不会被后续
  PASS 覆盖。产品身份/凭据和原始配置留在隔离目录。
- `audit-v1.json` 独立完成 2951/2951 检查、绑定 51 个证据引用，issues/pending 均为空；
  逐项重哈 source-before/after 与当前树，复核 QA 日志/环境、两个真实负控和产品 ELF。
  SHA-256 为 `50344b4f3d25baf7e86b0352ff88d15f6cc8bf2957164f55aaf8d6063c6b0266`。
  QA 前后 netns 均空、7 个 host link 名称相同；稍后只读匹配两产品 ELF 的 argv[0] 和
  本隔离目录所属 Auth helper SPEC，owned-live/unreadable 均空。这是限定的观察 cut，
  不构造历史 PID/PGID/FD 连续所有权、额外 RF3 全内容 hash 或掉电资格。

仅属同宿主 Linux 进程/网络和本机持久恢复边界。HashiCorp 多成员 WAL/native 转换与
operator drain/fence、weighted 单 Writer 性能差距、在线 RAID/EC 重建期间写入、当前 HEAD
百万级复验、跨物理机和物理掉电资格仍未闭合。旧正式证据不追授给本候选。
