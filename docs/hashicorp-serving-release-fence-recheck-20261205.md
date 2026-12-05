# HashiCorp serving release fence recheck（2026-12-05）

本步收紧 state8 `release_pending` 的授权发布窗口。此前 coordinator 只在进入 release_pending 前读取一次 source Authority fence，而 serving release executor 按成员顺序发布 grant；中途 fence 被清除时，后续成员会停止，但之前的 grant 可能已经持久化。

`ResumeHashiCorpFirstStartServingReleaseWithMemberCheck` 新增 caller-owned member check。每个成员在写 serving-history intent 或 authorization 之前执行一次检查；检查失败返回零结果，已完成的前序成员字节保留，供后续显式 rollback/recovery 处理。旧 `ResumeHashiCorpFirstStartServingRelease` 保持字节和调用兼容。

state8 coordinator 默认路径使用该入口，对 weighted/HashiCorp source 逐成员重新读取并校验 durable fence 的 migration/Authority/native/destination/source-cut 绑定。非 durable-fence source 保持旧路径。该检查缩短了 stale-fence 窗口并使中途变化 fail closed，但检查与下一次文件发布之间仍不是分布式原子操作；必须由后续 Authority operation token/hold 和 started fenced rollback 闭合，不能把本步称为完整 fencing。

## 验证

- `TestFirstStartServingReleaseMemberCheckStopsBeforeNextGrant`：第二成员检查失败时只保留第一成员 grant，不发布第二成员或 `.complete` 标记。
- 真实流程：

  ```text
  COMPACTFS_META_INITIALIZATION_ROLLOUT_ROOT=/srv/compactfs-xfs/disk2/agent-transition-member-check-20261205 \
    CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
    -run '^TestMetaInitializationTransitionRolloutProcesses$' -count=1 -v
  ```

  三 Meta/三 RF3 Data 子进程真实走过 whole capture、release_pending、逐成员检查和 serving；同宿主 loopback 证据，不是跨物理机、掉电或正式性能资格。

本步没有改变卷/WAL/snapshot/RPC 格式，没有新增 source fence 的 operation token，也没有执行 started/admitted rollback；后两项仍是 OPEN。
