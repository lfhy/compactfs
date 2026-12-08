# Started-rollback 控制复制根（2026-12-08）

## 结论

新增默认显式的产品步骤：

```bash
cpfs server migration-rollout started-rollback-control \
  --started-rollback-checkpoint .../checkpoint.json \
  --started-rollback-target-proof .../target-proof.json \
  --started-rollback-completion-dirs .../completions.json \
  --started-rollback-intent-dirs .../intents.json \
  --hashicorp-target-manifest .../target.json \
  --hashicorp-target-state-dirs .../state.json \
  --started-rollback-control-dirs .../control.json \
  --started-rollback-control-manifest .../control-manifest.json \
  ...
```

它在 `target_stopped` checkpoint 之后、quarantine 之前执行：

1. 校验 checkpoint 的 `target_stop` proof digest 与 retained target proof 一致；
2. 校验 durable started-rollback intent 的 migration/token/fence/inventory 绑定；
3. 重新加载每个成员的 stop completion，要求全部等于 proof 的
   `post_stop_inventory_sha256`；
4. 重新 Inspect 停止的原根，要求聚合 digest 仍等于该 proof digest；
5. 把每个成员 Authority 根逐字节复制到显式控制根（sibling 临时目录 →
   per-file fsync → 目录 fsync → atomic rename → parent fsync）；
6. 重新 Inspect 控制根，要求聚合 digest 与停止原根一致；
7. 发布 canonical、no-replace 的 control manifest，记录源/目标路径、
   target/proof/inventory digest 和成员集合。

原 stopped 根不被写入；控制面后续只从复制根启动。

## 为什么不是“直接启动原根”

HashiCorp Raft 启动会写 `hashicorp` term/log 状态，改变 target-proof 的
state inventory。quarantine 还要验证停止时的 digest，所以控制面必须从复制根
启动。该顺序与三进程 exact-End 演练一致：
[`meta-authority-control-three-process-20261208.md`](meta-authority-control-three-process-20261208.md)。

## 安全与幂等

- 目标/源/控制三个 map 都按 target manifest 精确成员集校验，路径不得为
  symlink、不得父子重叠；
- 控制目标已存在时，只有整棵树（相对路径、权限、内容）与源逐字节相同才
  接受；否则拒绝，绝不覆盖；
- manifest 已存在时，只接受 canonical identity 相同的记录；不同记录拒绝；
- 复制失败会清理临时目录，不会留下半棵树为最终路径；
- 命令不联系 Authority、不停止 target、不启动 Raft、不释放 operation。

## 实测

`cmd/cluster` fixture 使用真实三成员 HashiCorp target manifest 与
state（identity、bootstrap marker、raft.db、snapshots）：

```text
TestPrepareStartedRollbackControlCopiesIsExactAndIdempotent PASS 0.03s
TestPrepareStartedRollbackControlCopiesRejectsDrift PASS 0.02s
  wrong_inventory / source_and_control_overlap /
  destination_exists_with_different_bytes / tampered_source 全部拒绝
TestStartedRollbackControlManifestCodecRejectsDrift PASS
focused -race PASS 1.13s
cmd/server control CLI validation + target_stopped ordering PASS
```

覆盖：复制后控制根 digest 与原根一致、原根不变、重试返回同一 manifest
digest、源漂移/错误 inventory/路径重叠/目标已存在不同字节均 fail closed。

未覆盖：真实 target-stop RPC → completion 的产品全链（本命令只消费已存在的
completion/proof）、三进程 control cluster 与本命令的联合演练、跨机、掉电、
正式性能。下一步是 `started-rollback-end` 接受 multi-endpoint control runtime
并以当前 leader 执行 exact End。

