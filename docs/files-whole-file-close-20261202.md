# Files whole-file create/write/close（2026-12-02）

## 范围

本步在独立 worktree 增加可选的
`Client.CreateDataWriteClose(ctx, parent, name, body)`。它只处理新的
fixed/raw 单窗口文件：

`create_data_with_lease` -> `direct.begin_prepare` -> 三份 RF3 Data PUT
（canonical 对象已存在时零 PUT）-> 单一
`direct.publish_commit_close`。

最终请求沿用原有 placement + namespace ordered range、RF3 receipt
验签、writer lease/fence/expiry、CAS、quorum 和 native Apply/Sync。
成功后，服务端在同一 `Server.mu -> sharedFile.mu` 锁序内执行与
`file.close` 相同的 core fresh `Sync(true)`/`Close`，并保持原有
`revokeLeases -> delete handle -> delete handle plans -> refs-- -> files delete`
清理顺序。只有映射和 fresh sync/close 全部成功才返回 `durable_closed`。

旧 peer、capability=false、非 fixed/raw、history、append/CDC/压缩、
size 0、超过 chunk 或 `MaxIO`、以及没有 prepared external direct 的服务端
都在 mutation 前回退或拒绝。`VolumeInfo.WholeFileClose`、最终状态和结果字段
均为可选 wire 能力；卷格式未改变。

`WholeFileCloseResult.Path` 记录本次实际执行的分支：`combined`、
`ordinary_fallback` 或 `create_lease_fallback`。它由返回路径直接赋值，不从
协商 capability 推断，供基准区分真实命中和回退。`ordinary_fallback` 表示
whole-file final 回退到普通 write/sync/close，并不保证 create 本身未采用
可选 create lease；空值表示尚未确定执行分支。`Outcome`/`Closed` 仍只描述
持久化与关闭结果。

## 恢复与未知结果

- final 只发送一次。传输错误、取消、畸形响应或未知 ACK 都不重放该 final，
  也不改走 scalar publish。
- canonical-hit 的 core commit 可能在 namespace mapping 已发布后才由
  `SyncMetadata` 失败返回普通错误；该分支因此保留 `unknown`，不会误报
  `rejected`，并保留 handle 供普通 Close。
- mapping 已提交但 fresh sync/close 失败时返回 non-nil `File` 和
  `Object`、`Closed=false`、outcome
  `mapping_committed_close_pending`；handle、plans 和 refs 保留，供同一
  handle 的普通 Close 重试。
- handler 前的 session/handle/quiesce/lease 拒绝在 wire reply 中明确标为
  `rejected`，不会被公开 API 误报成 unknown。旧 peer 或 capability 回退仍
  使用 `WriteAt -> Sync(true) -> Close`；内容已 Sync、仅 Close 失败时同样返回
  `mapping_committed_close_pending` 并保留同一 handle 供重试。
- 普通成功 `file.close` 与 whole-file final 关闭后都保留一个有界
  completed-handle tombstone。只有同 principal/session/handle 的下一
  `file.close` 幂等成功；不会吞掉任意 `EBADF`，也不会开放读写或租约。
  tombstone 以 `MaxHandles` 为上限 FIFO 淘汰，并在 session 成功退休时清理。
- final 已持 `Server.mu` 时的 indeterminate/panic 路径调用
  `enterCreateLeaseRecoveryLocked`，不会自锁；panic-after-durable-proposal
  安装 sticky recovery barrier 且不返回成功。
- 重连对 `WholeFileClose` 做不可变 capability 校验，禁止静默降级。
  `beginPrepare` 在与 capability/MaxIO/chunk 相同的 `connectionMu` 快照下
  读取 `NamespaceID`。

## 验证

在 worktree
`/srv/compactfs-xfs/disk4/cpfs-wholefile-20261202a` 执行并通过：

```text
gofmt: PASS
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -count=1: PASS
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/files \
  -run 'Test(CreateDataWriteClose|WholeFileClose)' -count=1: PASS
CGO_ENABLED=0 GOWORK=off go test ./fs/core -count=1: PASS
CGO_ENABLED=0 GOWORK=off go vet ./fs/cluster/files ./fs/core: PASS
CGO_ENABLED=0 GOWORK=off go test ./...: PASS
CGO_ENABLED=0 GOWORK=off go vet ./...: PASS
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .: PASS
```

Files 条件测试覆盖三 voter 与三 RF3 Data、精确 3 PUT、canonical 零 PUT、
两个 ordered range、旧 peer 回退、capability/reconnect、bad receipts、
lease/fence/session 竞争、quiesce、取消、unknown/malformed final ACK 不重放、
completed tombstone、真实 core fresh Sync/Close 失败及同一 handle 重试、
handler 前拒绝的显式 outcome、旧 peer 回退 Close 失败及同一 handle 重试、
旧 peer 回退 Close 成功但 ACK 丢失后的幂等重试、late Apply、持久提案后
panic、canonical-hit 映射发布后的 Sync 失败。

## 未完成与证据边界

未运行：全包 race、重型基准或 A/B。

现有 fixture 是同一宿主、测试进程内的真实加权三 voter、三个 Data HTTP
endpoint 和认证 RPC 机制证据；不是跨物理机、网络分区、进程 SIGKILL
reopen 或物理掉电证据。late Apply/panic/quiesce 只验证 fail-closed 机制。
体积、吞吐收益、正式 Multi-Writer 资格以及历史约 20.54x 写差距仍 OPEN。
