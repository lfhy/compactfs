# HashiCorp operator snapshot × started-rollback control-only（2026-12-09，FIXED scoped）

本记录是一次真实三进程产品实验发现的生产切换阻塞，不是实现完成记录。

## 1. 实验

在 HEAD `7319c72e` 的产品 ELF 上运行
`TestMetaInitializationTransitionProductRolloutProcesses`（真实三 Meta + 三 RF3 Data，
HashiCorp 引擎），在 started-rollback 开始前通过真实 admin control RPC 执行：

```bash
compactfs server snapshot create -c <empty.toml> \
  --cluster-config <admin.json> --server <current-leader> --timeout 1m
```

快照成功并返回：

- generation 2
- last included index 324
- last included term 4
- bytes 83787
- SHA-256 `bf9b17b3f075bb4d11aeee85560ea86b1404c40abb44e5df51ff52191616ec1f`

随后 started-rollback 完成 target-stop、三个 stopped marker 和 target proof，并复制三个
stopped root 启动 control-only 进程。此时 meta-2 启动失败：

```
start HashiCorp Raft: hashicorpraft: start raft: failed to load any existing snapshots
authority raft fsm snapshot order violation: control-only restore requires an older validated startup snapshot
```

另外两个 control-only 进程可以启动，但三成员无法选出 control leader，生命周期不能继续到
quarantine/End。被复制的 meta-2 根同时包含旧启动快照 `1-1-…` 与本次新快照 `4-324-…`；
不再存在“严格早于 FSM watermark 的已验证启动快照”，于是
`ErrRaftFSMRestoreOrder` 拒绝了恢复。

## 2. 结论（修复前）

- 真实三进程 HashiCorp **operator snapshot 本身成功**（leader admin RPC 返回 generation/
  index/term/bytes/SHA），但“先创建新快照、再走 started-rollback control-only 复制”目前
  **不能组合**。
- 这是产品生产切换的 OPEN 项：要么让 control-only 明确选择/接受一个可验证的启动快照
  （不能放宽到任意新快照），要么规定 operator snapshot 与 started-rollback 的操作顺序并
  持久门禁；不能用测试跳过或重试掩盖。
- 最初的测试探针改动已回退；第 3 节的修复不改变 snapshot envelope、Raft 配置、
  checkpoint 或卷格式。
- 同宿主 loopback 证据；跨机、掉电、24h、正式性能仍 OPEN。

## 3. 修复

根因不是 operator snapshot 本身，而是 control-only 的启动恢复分支只接受
“**严格早于** FSM watermark 的启动快照”。HashiCorp 的 Raft snapshot index 会包含
leader no-op/configuration index；故障根中 watermark 为 `index=251, sequence=35`，
operator snapshot 为 `index=324, sequence=35`，快照没有推进任何应用序列，却不再满足
“严格更旧”条件。旧代码因此把“没有可重放尾部”误判成“不能证明恢复”。

修复位于 `fs/cluster/authority/raft_fsm.go`：control-only 遇到 Raft index 高于
watermark 的启动快照时，只有以下全部条件成立才接受，否则仍返回
`ErrRaftFSMRestoreOrder`：

- snapshot 的 application cut（`last/committed/applied/head_hash`）与本地完全一致；
- `domain_applied` 完全一致；
- snapshot 内完整 journal 前缀逐条与本地 durable journal 的 sequence/hash/decision 一致；
- migration fence 与 control、deletion fence、serving drains 与本地完全一致。

接受路径不写回 authority.db、不改变 watermark、不注册 native domain，也不放宽到
“snapshot 应用 cut 前进”。它只把 HashiCorp 的 no-op/configuration index 与 Authority
application sequence 解耦。

## 4. 验证

- 新增 `TestSnapshotStartupControlOnlyAcceptsNewerRaftIndexAtSameApplicationCut`：真实
  HashiCorp 单节点创建带 fence 的 operator snapshot，打开 control-only 副本，验证
  equal-cut 快照被接受且 durable bytes 不变；同时验证伪造 `Last+1` 的应用推进仍被拒绝。
- `TestMetaInitializationTransitionProductRolloutProcesses` 现在在 started-rollback 前
  真实执行 `server snapshot create`（generation=2、index=314、term=4、bytes=83831、
  SHA-256 `69dd031e…`），再走原有三 Meta + 三 RF3 Data、两次 SIGKILL、control copies/
  three control-only/quarantine/End 生命周期；PASS 11.82s，control leader meta-3 term5，
  checkpoint=`closed`。
- 仅同宿主 loopback；跨机、物理掉电、24h、正式性能不是本记录结论。

## 3. 复现边界

失败根目录保留在
`/srv/compactfs-xfs/disk4/cpfs-hashicorp-snapshot-3p-20261209/meta-initialization-rollout-1705455449`，
包含两个快照、control copy 和 `started-rollback-control-meta-2.log`。该目录是隔离测试证据，
不得作为 /data1 清理对象。

