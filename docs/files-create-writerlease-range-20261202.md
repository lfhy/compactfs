# Files create + writerlease ordered range（2026-12-02）

## 范围

本步新增可选的 `create_data_with_lease` 协议方法和 SDK
`Client.CreateDataWithLease`。它把原 `namespace create` 与
`writerlease Acquire` 放进同一条 weighted Authority `TransactBatch`，并让
首个匹配的 fixed/raw 完整窗口 `WriteAt` 复用创建时已经持久化的 lease，省掉一次
writerlease Authority 命令。原 `CreateData`、旧 peer 和所有不满足条件的路径保持
原有行为。

Eligibility 在服务端、取得 name/quota/handle ownership 之前确定：weighted-only
batch committer、fixed chunking、raw encoder、无 history、direct
`publish_commit`、`begin_prepare`、可选 prepared create/acquire 接口和
`1 <= size <= chunk_size`。HashiCorp、paired、非 weighted、CDC、history、旧
peer、size 0 或越界均不广告/不使用新能力，并回到原 create 路径。

## 实现

- `meta.PreparedCreate` 在 `mutationMu`/`dirLock` 下验证 parent/name、分配
  prospective inode、执行 quota admission 并生成与普通 create 等价的 v6
  namespace payload。RAM dentry/inode 只在整条 range 成功且 `Publish(first)`
  精确绑定预期 sequence 后发布。
- `writerlease.PreparedAcquire` 在 batch prepare callback 内调用现有
  `planAcquisition`，使用服务端生成的 lease ID；命令仍由原 WAL-only FSM Apply
  和 native Sync 持久化。计划不进入 RAM，也不充任内存锁或 TTL fencing。
- `create_data_with_lease` 用一个 callback 返回两个原始 domain payload：
  `namespace` create 在 `first`，`writer-lease` acquire 在精确 `first+1`。
  `TransactBatch` 仍执行 weighted leader/readiness/activation、既有 quorum、
  Raft durable range 和有序 Apply。
- 成功且结果身份连续后，服务端先发布 namespace RAM，再安装共享 file/handle，
  并把精确 lease record 与首窗口 plan 挂到该 file。第一个
  `direct.begin_prepare` 仅在 session/handle/offset 0/size/expiry 和窗口完全
  匹配时采用此 lease；不匹配时同步释放已持久化 lease 后走普通 Acquire。
- `VolumeInfo.CreateWithLease` 是跨重连不可变的能力位。客户端只对明确
  `fallback` 响应回退到旧 `create_data`；errno、取消、传输错误、畸形响应和
  `ErrIndeterminate` 都不重放 mutation。

## 正确性边界

`TransactBatch` 是有序持久前缀，不是跨 domain 原子业务事务。namespace command
可能 Apply 而后续 lease command 失败；反向不会发生，因为 create 固定在前。成功
返回等待整条本地 range Apply/Sync 完成，但未知 ACK 只能保守处理。

Definite pre-range failure 释放 name、quota 和 cleanup ownership，不提案。未知
range 结果不调用普通 Abort，不重试、不回退旧 create；prospective inode 被跳过，
quota 保守 commit，已知 planned lease 只做 exact best-effort cleanup。该处理避免
延迟 Apply 后复用 inode，但不宣称已经完成在线 recovery。

未知结果发生时，服务端先安装 sticky mutation barrier，再在仍持有 namespace
exclusive `mutationMu`/directory reservation 时设置 namespace poison，之后才释放
两把 gate。所有 namespace mutation 在取得 `mutationMu` 后、以及 quota/name 校验
之前都必须检查 poison；已经通过 header/Gate 并等待该 gate 的 create、link、
rename、xattr、update 等请求因而只能返回
`ErrNamespaceRecoveryRequired`/`EBUSY`。`blockedByQuiesce` 和 `write.plan` 同样
fail closed。RAM 中不发布 uncertain dentry，只把 prospective inode 推进为不可复用；
读取已发布状态仍可用。恢复方式是进程重启后由 native applied image 重建 RAM，
不是在线 rollback，也不宣称跨 domain 原子性。

创建 lease 在首写采用、保留失败、handle/session close、expiry 和 server close
路径上恰好转移或释放一次 cleanup permit。首写不匹配时，旧 lease 在普通 Acquire
前同步 Release；如果该 Release 结果未知，本次首写失败而不并发取得冲突 lease。

RF3 receipts、placement publication、namespace mapping、native Sync、quorum、
CAS、Lease/Fence 和“确认即持久”边界没有关闭或放宽。卷格式和 wire version 不变；
仅新增 optional JSON capability/status/method。

## 测试

- `fs/meta/prepared_create_test.go`：exact Apply 前不发布、unbound 后仍可 Bind、
  sequence mismatch 无发布、name/quota/gate 释放、一次性 preparer、未知结果跳过
  inode，以及 indeterminate 后 create/link 都被 namespace poison 拒绝。
- `fs/core/prepared_create_test.go`：quota admission 后 payload 失败回滚、
  Publish-before-Bind、成功发布后 handle/name 可见、Abort 后继续 create。
- `fs/cluster/files/create_with_lease_operation_test.go`：三个认证 weighted voter
  和三个 RF3 Data server 的一条 Raft range 两个 payload、`seq+1`、两域
  `DomainApplied` marker、可读文件、首写复用 create lease、close/expiry/
  mismatch cleanup、name conflict 零提案且不分配 inode/lease、旧路径能力回退、
  未知 ACK 单次提案且不发布/不重试 inode、延迟 native Apply 后仍保持 barrier，
  以及已准入的同名 create 在 poison 下被拒绝。另有 prepare 后 panic、
  Publish 后 handle install failure、committer 返回 results 加普通 error、old
  peer 已准入 scalar create、quiesce/proof、write plan 与 direct begin/prepare
  的 fail-closed 负控。
- 既有 Files 全包测试覆盖旧 `CreateData`、begin/prepare、placement+namespace
  range 和 close lifecycle；没有删除或放宽原测试。

上述三 voter/RF3 是同一测试进程中的真实三个 Authority 实例、离线 Raft link 和
三个 Data server。它证明机制和有序 Apply，不代表跨物理机网络、进程崩溃窗口、
物理掉电或正式性能资格。

## 验证与限制

worktree：`/srv/compactfs-xfs/disk4/cpfs-createlease-20261202a`；分支
`feat/create-lease-batch`；主线基线 `ab640415`。实际验证命令和结果记录在提交
前后的 `.agents/note/CURRENT.md` 与本报告更新中。

隔离 worktree 已通过 `CGO_ENABLED=0 GOWORK=off go test ./...`、
`CGO_ENABLED=0 GOWORK=off go vet ./...`、纯 Go build，以及 `fs/meta`、
`fs/core`、`fs/cluster/writerlease` 全包 race 和新增 Files recovery 单元的定向
race。一次把 full suite 与多个 race 同时压在同一宿主时 `cmd/server` 失败；隔离
重跑该包和 full suite 均通过，因此没有把那次并发负载结果改写成 PASS。

本步没有执行预声明 A/B，不能声称吞吐提升。匹配首写理论上少一条 writerlease
Authority 命令，但 20.54× old/current gap、正式 10k/100k、跨机、掉电和
HashiCorp production rollout 仍 OPEN。
