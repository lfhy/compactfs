# Serving drain 产品生命周期（2026-12-09）

本记录在 `357441f2` 的复制型 per-member serving-drain 控制记录之上，补上 Meta 产品
半边：owner barrier、canonical evidence、admin RPC、CLI、generation admission 与
activation 拒绝。它没有把同宿主单进程测试冒充成三进程、外部 supervisor、跨机或掉电
生命周期。

## 已实现

- `Authority.BeginServingDrain` 的现有约束保持不变：只能由当前稳定 leader 为本成员
  采样；follower barrier+转发仍未实现，并继续 fail closed。
- `cmd/server` 的 `beginMetaServingDrain` 在同一个 `Files.Quiesce` callback 内：
  - 等待已准入 mutation 排空；
  - flush 全部 shared file；
  - 有 writeback 时等待 `FileSystem.Sync`，否则等待 `SyncMetadata`；
  - 读取 callback-scoped `QuiesceProof`；
  - `json.Marshal` 后转成 Authority 要求的 canonical JSON object；
  - 调用 `BeginServingDrain` 并绑定当前 applied/head cut。
- `QuiesceProof` 的 `Version/ClusterID/NodeID/Namespaces` 必须与 live Authority cut
  的成员一致；空 namespace 集合、缺 proof 或对象身份漂移均失败。callback 进入后使用
  detached context，避免 admin 连接断开把已经开始的共识提案变成无记录的结果。
- `metaServiceGeneration` 新增可选 applied-drain 读取。生产 scope 和每次新 Files
  generation 都注入 `authority.ServingDrain`；`Gate`、`Admit`、direct mapping 和
  create-with-lease 在同一个 fresh/live generation 检查中返回 `EBUSY` +
  `ErrServingDrained`。这不依赖进程内 mutex 或 TTL：状态来自复制 Apply。
- Meta activation loop 读取自身 NodeID 的 applied drain：
  - 已发布的 Files generation 会退休；
  - 退休后不再重新打开；
  - 重启后的成员即使 Authority `Active`，也不会发布 Files service，`/healthz`
    保持 503。
- 新 admin 方法：
  - `authority.serving_drain.begin`：只接受严格空对象；没有 owner barrier 时
    unavailable；重复 begin 返回 conflict，绝不生成第二个 epoch。
  - `authority.serving_drain.status`：严格空对象，返回 contacted process 已应用的
    活动 drain 集合；这是诊断读，不是 quorum-linearized read。
  - `authority.serving_drain.end`：必须精确 `node_id` + `id` + `epoch`；错配在任何
    提案前 conflict。
- 新 CLI：
  - `compactfs server drain begin`
  - `compactfs server drain status`
  - `compactfs server drain end --node-id ... --id ... --epoch ...`
- 为让 owner evidence 通过现有 migration-evidence 校验，Meta client queued proof 现在
  统一经 `canonicalJSONObject` 做固定键序编码。此前直接 `json.Marshal(QuiesceProof)`
  使用 struct 字段顺序，会被 Authority 的 canonical-key 校验拒绝；这同时修复了既有的
  migration fence owner-evidence 路径。

## 已验证

- `TestAdminServingDrainHandlerRequiresAdminStrictJSONAndExactEnd`：non-admin、
  strict JSON、重复 begin、错 node/id/epoch、精确 End 与幂等 End。
- `TestBeginMetaServingDrainSamplesBarrierAndClosesGenerationAdmission`：真实单 voter
  weighted Authority + 真实 bolt metadata/Memory backend Files service；证明
  `QuiesceProof` 被持久化、generation `Gate` 在线性化 cut 上返回 `EBUSY`、重复
  begin 不产生新 epoch、精确 End 恢复 admission。
- `TestServingDrainCLIBeginStatusAndExactEndThroughProductRoute`：真实 admin RPC、
  `newMetaMigrationAdminHandlerWithOwnerDrain`、产品 CLI begin/status/end，错 epoch
  在提案前 conflict，精确 End 后 generation 恢复。
- CLI 严格参数、非 admin 拨号前拒绝。
- 聚焦命令：
  - `CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority -run TestAdminServingDrain -count=1`
  - `CGO_ENABLED=0 GOWORK=off go test ./cmd/server -run 'TestBeginMetaServingDrain|TestServingDrainCLI' -count=1`
- 全包结果：
  - `fs/cluster/authority` PASS 138.869s；
  - `cmd/server` PASS 54.631s。
- 同一提交顺手修正 product-capture 测试的换主重试：admin handler 把 typed
  `ErrNotLeader` 映射为 `cluster.CodeUnavailable` 的 RPCError，测试按该 code
  重试，且只在 observer 尚未进入（计数为 0）时重试；单独 `-count=10` PASS
  4.132s。

## 明确 OPEN

- follower drain：需要 follower 本地 owner barrier 与 leader 转发协议；当前拒绝。
- 外部 supervisor 真实三进程：本记录只有单进程真实组件测试；同宿主三进程产品 ELF 的
  begin → leader SIGKILL → same-root restart → replacement → 第二 leader SIGKILL →
  drained leader 拒绝服务 → 精确 End → 重新 activation 与写读，已在
  [三进程记录](authority-serving-drain-three-process-20261209.md) 中闭合。该记录同时
  修复了“drained leader 无法 self-end”的活动性缺陷；外部 supervisor 编排仍 OPEN。
- 跨物理机、物理掉电、24h retention、正式性能。
- 进程被 SIGKILL 时已经进入 callback 但尚未 Apply 的 proposal 仍按 Authority 的
  indeterminate 规则处理；CLI 重启后应从 `status` 读取，不得按“没有 drain”处理。
