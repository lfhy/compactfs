# Migration rollout binding rerun (2026-11-26)

当前 `953e70b` 在 disk4 隔离 TMPDIR 下复跑了 coordinator 与 fence 命令层的绑定回归：

```text
TMPDIR=/srv/compactfs-xfs/disk4/cpfs-rollout-953e70b/tmp \
CGO_ENABLED=0 GOWORK=off go test ./cmd/cluster -run \
'Test(MigrationRolloutPersistsPhasesAndProof|MigrationRolloutRetriesPersistedIntentAndRejectsBadProof|MigrationRolloutResumesStoppingIntent|HashiCorpRolloutBindsTargetIdentityAcrossResume|HashiCorpRolloutPreflightRejectsChangedMemberState)$' \
-count=1 -timeout=10m
ok  github.com/lfhy/compactfs/cmd/cluster  0.086s

TMPDIR=/srv/compactfs-xfs/disk4/cpfs-rollout-953e70b/tmp \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server -run \
'^TestMigrationFence(CLIUsesAuthControlPathAndNode|RolloutBindingRejectsMismatchedIdentity|EvidenceRejectsFinalSymlink)$' \
-count=1 -timeout=10m
ok  github.com/lfhy/compactfs/cmd/server  0.012s
```

第一组通过真实子进程 argv helper 验证 coordinator 把同一 rollout ID、fencing phase、Authority/native IDs 和 Meta/Auth evidence 路径传给外部命令，并覆盖重试、目标身份篡改和 proof 拒绝。第二组通过本地 Auth HTTP 服务验证 `migration-fence fence` 在发布响应前校验这些环境绑定。

这是同宿主、隔离目录和本地 HTTP/子进程证据；helper 不执行真实服务 stop/start、native drain 或跨节点 fencing，也不证明跨物理机网络、物理掉电或生产切换。
