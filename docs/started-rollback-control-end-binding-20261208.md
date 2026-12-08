# Started-rollback：把 End 绑定到复制出来的控制集群（2026-12-08）

## 结论

`server migration-rollout started-rollback-end` 现在可以接受控制复制 manifest，
把 End 从“被 quarantine 的原 Authority 端点”切换到“从逐字节复制根启动的
control-only 集群”，并由运行时自行解析当前唯一的 ready leader：

```bash
cpfs server migration-rollout started-rollback-end \
  --started-rollback-runtime .../runtime.json \
  --started-rollback-control-manifest .../control-manifest.json \
  ...
```

`runtime.json` 新增可选块（旧文件保持 canonical，不需要迁移）：

```json
{
  "authority": {"endpoint": "...", "admin_config": "..."},
  "members": {"meta-1": {"endpoint": "...", "admin_config": "..."}},
  "control_members": {
    "meta-1": {
      "endpoint": "https://<host>:<port>/v1/control",
      "admin_config": "/path/admin.json",
      "directory": "/path/retained-control/meta-1/authority"
    }
  }
}
```

`control_members` 存在时 `authority` 可省略；二者并存时 authority 仍会被校验，
但 End 只使用解析出的控制 leader。

## 绑定与门禁

1. `cmd/cluster` 新增离线校验
   `ValidateStartedRollbackControlManifestForEnd`：control manifest 的
   migration/authority/native identity、target digest、target proof digest
   （重新计算 canonical proof 摘要）、`post_stop_inventory_sha256`、成员集摘要
   必须与 retained target proof、held operation、target manifest 完全一致；
   目标仍在 serving 或有 accepted write 时拒绝。它不打开 store、不启动 Raft。
2. `cmd/server` 的 `bindStartedRollbackControlMembers` 要求 runtime 的
   `control_members` 与 manifest 成员一一对应，`directory` 必须等于 manifest
   记录的控制复制根；额外成员、缺失成员、指向别处、复用 stopped target 端点
   或复用单一 Authority 端点全部 fail closed。
3. `resolveStartedRollbackControlLeader` 逐成员用各自的 admin 凭据读取
   `authority.migration.status`，要求恰好一个 `Ready && !Pending && Role=Leader`
   且 `LeaderID == NodeID`、cluster 等于 target cluster、
   consensus=`hashicorp-raft`、并携带与 caller operation 逐字段一致的 durable
   hold；所有可达成员必须在同一 term 指向同一 leader，出现第二个 leader、
   不同 term、或 leader 没有精确 hold 都会失败而不是按字典序挑一个端点。
   容忍不可达成员，但 leader 必须是实际应答的成员。
4. End 复用既有路径：`OwnerDrainCallback` 先在 leader 上回放精确 Begin，
   再执行 exact-token End，checkpoint 仅推进 `quarantine_partial →
   hold_ended → closed`；`closed` 仍走幂等终态校验。

## 证据

- 单元：control manifest × proof × operation × target 的正常/漂移
  （inventory、proof digest、token、缺成员、serving）测试通过。
- 单元：runtime 新增 `control_members` 的 canonical 往返与负向（缺 admin
  config、相对目录、重复 endpoint/directory、非 control 路径）通过。
- 单元：leader 解析在“一个 leader + 两个一致 follower”下返回该 leader；
  两个 leader、follower 指向别人、term 不一致、leader 缺精确 hold、
  cluster/consensus 漂移、完全无 leader 全部拒绝。
- 真实进程：既有三进程 control-only 测试新增产品 leader 解析断言，
  三份复制根选出的 control-2 被 `resolveStartedRollbackControlLeader`
  解析为 `meta-2`，term=3，与 `/replicaz` 观测一致（PASS 3.87s，
  disk4 隔离根、loopback/mTLS、真实产品 ELF）。

## 边界（不得外推）

- 仍未跑通“真实 target-stop RPC → stopped marker → target-proof →
  started-rollback-control → quarantine → 三进程 control-only →
  started-rollback-end → `closed`”的整条产品 CLI 链；本步只把 End 侧
  输入、绑定与 leader 选择做成产品行为，并在真实三进程集群上验证了
  leader 解析。
- 同宿主 loopback；跨物理机、物理掉电、正式性能仍 OPEN。
- 控制复制 manifest 仍是同宿主文件产物，不构成跨机传输证据。


## 追加：quarantine 也绑定到控制复制集群（同一提交内的同族修复）

`started-rollback-quarantine` 原本还要求 `runtime.authority.endpoint` 上的
“原 Authority”处于活动状态。但 target-proof 已经把全部 target 进程停掉，
原端点不可能再应答，所以这条链在真实拓扑下不可达。现在 quarantine 与 End
共用 `resolveControlBoundAuthority`：

- 同一个 `--started-rollback-control-manifest` 加 `control_members` 输入；
- 同样的 manifest×proof×operation×target 离线绑定与“每个成员恰好打开
  manifest 记录的复制根”门禁；
- 同样的唯一 ready leader 解析与精确 hold 校验；
- quarantine 随后只移动/校验停止的原根，控制副本不受影响，End 再读取
  同一 manifest。

负向测试证明：缺失或多余的 `control_members` 会在任何 RPC 之前失败。既有
不带 manifest 的旧路径保持不变。
