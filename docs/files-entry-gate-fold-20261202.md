# Files whole-file entry-gate fold（2026-12-02）

## 范围

本步为完整 whole-file 写路径的 `create_data_with_lease` 与
`direct.publish_commit_close` 增加显式的内部入口 Gate 复用。它们已经各自拥有
一个真实 weighted Authority 写 range，因此不再在进入 handler 前额外执行一次
只读的 fresh generation Gate：

- create：先执行一次 Status-only generation admission；随后在
  `Authority.TransactBatch` 的 prepare callback 内、任何 command 编码和
  proposal 之前再次执行 admission。原 namespace create 与 writerlease
  Acquire 仍位于同一个 two-payload ordered range。
- final close：只对启用的 `direct.publish_commit_close` 复用原有
  `DirectCommitAdmission`。该检查仍在 placement+namespace ordered range 的
  prepare 中，与 writer lease、fence、expiry 和 CAS 一起完成；canonical-hit
  的独立 namespace commit 也保留同样的 strict admission。
- 普通 `create_data`、`direct.begin_prepare`、`direct.publish_commit`、
  `direct.commit`、state/read 以及未来方法都不复用入口 Gate。
- 旧 peer、非 weighted 或 HashiCorp 组装、零值配置时仍走原入口 Gate。真实
  `create_data_with_lease` 请求若因尺寸/history/cleanup 等条件返回无 mutation
  的 fallback，它不会单独变更状态；客户端随后发出的 scalar `create_data`
  重新经过原入口 Gate。wire、协议 capability、卷格式和 CLI/TOML 不变。

`ServerConfig.EntryGateFold` 是该服务端组装能力，不是对新客户端广告。
`NewServer` 对不完整配置 fail closed：create fold 必须有 service Gate、真实
`CreateLeaseBatch`、`RequireDurableLeases` 和有效 lease manager；final fold
还必须有 strict generation admission、durable lease、publication-batch store
和 prepared-direct mapping。

## 正确性与拒绝边界

create 的 handler 预检只是尽早拒绝已经在本地观察中过期的代际；权威检查在
Authority gate 内、`CreateLeaseBatch` prepare 首部再次执行。此时 Files 尚未
Bind namespace sequence、尚未准备 writerlease payload，Authority 也尚未编码
command 或分配 proposal index。任何一次 admission 失败都会走现有 definite
pre-index failure：释放 prospective inode/quota reservation 和 cleanup slot，
不发布 dentry、handle 或 lease，不设置 indeterminate recovery barrier。

final close 不增加 gate 外检查。`DirectCommitAdmission` 和 durable lease 验证
仍在真正 mapping range 内；stale/revoked/expired/CAS mismatch 在分配索引与
proposal 前返回。canonical-hit 与 combined 分支分别继续使用原有 native
commit 或 placement+namespace batch，不因入口 Gate 被省略而绕过最终检查。

本步不减少：
- create 的一个 two-payload Raft range 或 Quota/namespace 写入；
- final 的一个 placement+namespace ordered range；
- 三副本 RF3 PUT、receipt 验签、native Apply/Sync；
- mapping 后的 core fresh `Sync(true)`/Close 或 `SyncMetadata`；
- Lease/Fencing、CAS/expiry、quorum 和“确认即持久”边界。

它对完整 whole-file 路径的理论变化是 fresh read admission 数量 `6 -> 4`：
去掉 create 与 final 的 dispatcher entry Gate，保留 create range 的 Authority
gate、begin/prepare 的 generation-bound signing view、final range 的 Authority
gate 及其各自内部检查。这里没有把 Status-only admission 冒充 quorum read，
也没有把减少一次读等待冒充吞吐收益。

## 验证

新增定向测试覆盖：

- create stale 在 reservation 前拒绝：无 Authority sequence、inode、name、
  lease、cleanup slot 或 recovery；
- create 在 `PrepareCreateFile` 后、proposal 前转为 stale：仍零 range、
  零 publish，并释放原 reservation；
- 成功 create 仍只有一个 `raftTx` 和两个 application payload；
- final combined 成功与 stale：后者零新 range、无 mapping、无 placement；
- canonical-hit final 仍执行 strict admission，stale 时无论 namespace
  还是 Authority 都不前进；
- fold 只匹配两个明确方法；不完整配置被 `NewServer` 拒绝；
- weighted Meta 组装把 create admission 与 direct admission 绑定到同一个
  captured generation，stale generation 返回 `ESTALE`。

本提交前已运行定向 normal/race、`go test ./...`、`go vet ./...`、纯 Go
build 与 diff 检查。正式 exact-ELF A/B 必须在提交后绑定精确二进制另跑；
在结果产生前不声明吞吐提升，20.54x 写差距仍 OPEN。全部证据仍限同宿主；
跨物理机、网络分区、物理掉电与生产 HashiCorp 切换不在本记录内。
