# HashiCorp 多成员 fresh state seed

本步新增 `authority.PrepareHashiCorpAuthoritySeed`，把已经通过
`LoadAuthoritySnapshotImageArtifact` 校验的 CPFSAIM1 应用快照，分别写入
HashiCorp 静态成员目录。每个成员使用 `hashicorpraft.PrepareFreshStaticSnapshot`，
生成 identity、静态 configuration log、`raft.db` 和带 CRC/SHA 校验的 snapshot；
成员目录在真实 `Node.Start` 恢复快照并完成 bootstrap marker 前保持
`initializing`，不会被当作 serving state。Linux 目录发布使用
`renameat2(RENAME_NOREPLACE)`，遇到并发目标或已有 serving 目录会失败且保留
staging；不支持该原子能力的平台直接 fail closed。

函数要求 Authority migration manifest、target manifest、source Authority 目录、
持久化 fence ID，以及 weighted source 的 canonical membership evidence sidecar；
它只接受 source 目录中与 manifest 精确匹配的 durable `MigrationFence`（其
destination 必须仍是 source engine），并在任何目标 staging 前复读 evidence、fence
和 weighted `raft/weighted-raft.db` 的 ConfigHash。每个成员的目标目录和 quarantine 目录必须与 source/image
互相不重叠。目标目录必须全部不存在，或全部已经能被 seed
inventory 只读校验；中途失败会把已生成的 staging/目标目录移动到 quarantine，
不删除源 Authority、快照 artifact 或部分结果。可选的 seed inventory 使用
no-replace + fsync，且与 serving 用的 `HashiCorpTargetStateInventory` 分开，避免
把 `initializing` marker 误当作已启动成员。

这一步生成的是目标共识的 fresh baseline，不是 weighted Raft WAL 到 HashiCorp
Raft log 的原位转换。应用历史由 CPFSAIM1 快照恢复，目标 Raft 从 index/term 1
开始；source fence 的安装路径已包含多数派 barrier，membership evidence 只绑定
配置身份证据，仍必须完成 operator drain/fence、
每个 Authority/native 目录切换和启动后的真实 readback。现有跨进程 mTLS、选主、
SIGKILL/restart 证据仍只代表同宿主 Linux，不代表跨物理机或掉电。

验证覆盖：

* `TestPrepareHashiCorpAuthoritySeedMaterializesEveryMemberAndIsIdempotent`：三成员
  seed、inventory、重复执行和源 artifact 保持；
* `TestPrepareHashiCorpAuthoritySeedQuarantinesPartialState`：第二成员 staging 冲突时
  第一成员被保留到 quarantine，目标目录不留下半成品；
* `TestPublishHashiCorpDirectoryNoReplacePreservesExistingDestination`：已有目标目录
  不会被发布阶段覆盖，staging 保持可审计；
* `CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority`。
