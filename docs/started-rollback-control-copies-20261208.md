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

## 2026-12-08 修订：控制复制必须保留整个 Authority 根（manifest v2）

初版（manifest v1）只复制 `<AuthorityRoot>/hashicorp` 子目录。准备真实全链时
发现 control-only 进程在 Raft 启动之前就要从 Authority 根重开 durable journal 与
target manifest（`authority.db`、`hashicorp-target.json`），只复制 `hashicorp`
会让复制根无法重开 fence/hold。因此：

- 复制单元改为整个停机的 Authority 根；
- manifest 版本升为 2，新增 `control_root`，并强制
  `destination == filepath.Join(control_root, "hashicorp")`；
- 复制配置的 `ControlDirectories` 由 `SourceRoots` + `ControlRoots` 取代；
  校验要求两个 map 与 target 成员集精确相等、绝对且无 symlink、源根必须是
  目录、控制根若已存在也必须是目录，成员间和源/控制间不得重叠；
- `started-rollback-control` 从 `--hashicorp-authority-destination-dirs` 读取源根；
  End 的 runtime `directory` 与 `control_root` 比对；
- 复制后仍 Inspect 每个复制根的 `hashicorp` 状态，聚合 digest 必须等于
  target proof 的 post-stop inventory digest。整根保留证明复制时刻的字节保真，
  绑定 proof 的仍是 HashiCorp 状态 digest。

v1 manifest 明确不兼容：它缺少 Authority 根，无法恢复 control-only 进程。
已有 v1 复制根不得改写原停机根来“补全”；必须从未被修改的原根重新复制。
复制根本身可保留或重建，指向它们的 v1 manifest 需重新生成。

未覆盖：真实 target-stop RPC → completion 的产品全链（本命令只消费已存在的
completion/proof）、三进程 control cluster 与本命令的联合演练、跨机、掉电、
正式性能。

