# Serving drain 真实三进程生命周期（2026-12-09）

本记录把 `b9724690` 的产品 serving-drain 从单进程组件证据推进到**同宿主真实多进程**
生命周期：真实产品 ELF 作为三个加权 Meta 与三个 RF3 Data 进程，通过测试自有 loopback
relay，在 `/srv/compactfs-xfs/disk4` 的隔离根上运行。它不是外部 supervisor、跨物理机、
物理掉电或 24h retention 资格。

## 时间线（单次运行的真实观测）

1. 三 Meta 选出 `meta-1`，`term=1 activation=1`；基线文件写入并读回。
2. `compactfs server drain begin` 通过产品 admin RPC 在真实 `Files.Quiesce` 内采样
   `QuiesceProof`（Files 身份 `meta`，Authority 成员 `meta-1`），记录 drain id/epoch=1。
   drain 生效后新的 create 返回确定的 `EBUSY` + `ErrServingDrained`。
3. `SIGKILL` 原 leader `meta-1`；`meta-2` 以 `term=2` 成为 replacement leader。
4. 从同一 durable 根重启 `meta-1`。它保留本地已应用的精确 drain；replacement 的
   `server drain status` 也返回同一 node/id/epoch。
5. 通过 replacement 提交一条新的应用 journal 记录（新文件写读），并要求重启成员把
   `Applied` 推到该 cut 之后，证明它确实重新跟随了 `term=2` leader，而不是只依赖本地
   旧磁盘状态。
6. `SIGKILL` replacement `meta-2`；`meta-1` 以 `term=3` 当选。它已经 applied 自己的
   drain，Files generation 拒绝发布，`/healthz` 保持 **503
   `Meta Files service is not published`**。
7. 通过该 drained leader 执行精确 `server drain end --node-id meta-1 --id ... --epoch 1`；
   End 提交后 activation 重试并发布 Files，health 恢复 200。
8. 经 `meta-1` 写入并读回 `drain-after.bin`，同时读回 baseline 与第 5 步经 replacement
   写入的 `drain-rejoin.bin`。

聚焦结果：`-count=3` PASS 5.09s / 4.65s / 4.27s（三次都走完整
begin→kill→restart→rejoin→kill→drain-fenced leader→exact End→write/read）。

## 本步骤发现并修复的两个真实缺陷

### 1. proof 身份空间错配（同一提交内修复）

`Files.QuiesceProof.NodeID` 是稳定 gateway 身份 `meta`，Authority `Status.NodeID` 是投票
成员 `meta-1`。旧实现要求二者字节相等，导致所有真实多 Meta `drain begin` 都返回
`ErrServingDrainMismatch`。现在要求：

- proof 版本正确；
- proof `ClusterID` 与 Authority cluster 相同；
- proof `NodeID` 非空且 namespaces 非空；
- drain 记录仍由 Authority 绑定真实投票成员 `NodeID`。

### 2. drained leader 无法 Self-Release（本次修复）

三进程测试先把集群推到“唯一 leader 正是被 drain 的成员”的状态，然后精确 End 失败：

```
unavailable: metadata authority requires recovery and activation:
serving drain end requires an activated leader
```

原因是 `EndServingDrain` 要求 `status.Active && status.Ready`，而 `Active` 只在 Files
generation 激活后成立；被 drain 的成员无法发布 Files，因此它当选后永远不可能 `Active`，
自己的 drain 也就永远无法清除。单节点或所有其他成员已丢失时会变成永久不可恢复。

修复（`fs/cluster/authority/serving_drain.go`）：

- End 仍要求当前 leader、Ready、稳定 applied cut；
- 允许 contacted leader 在 **不 Active** 时精确释放**它自己**的活动 drain；
- 结束任何其他成员的记录仍要求 `Active`；
- 新增 `TestServingDrainEndReleasesInactiveSelfLeader`：真实单 voter weighted Authority，
  人为进入“leader + Active=false”的新 term 状态，验证 foreign drain End 仍
  `ErrNotReady` 且记录不变，self drain 精确 End 成功且不影响 foreign 记录。

## 测试装置修正（不是产品缺陷）

首版测试在重启成员后只比较 Authority journal 的 `Last/Applied`，但这两个水位可以仅由
重启成员的本地旧状态满足。于是测试可能在 `meta-1` 还没收到 `term=2` 的 Raft tail 时就
`SIGKILL` replacement：

- `meta-1` Raft last 停在 `.../term=1`；
- priority-0 的 `meta-3` 持有更新的 tail（含 term-2 noop），它**可以投票但从不竞选**；
- 唯一可竞选的 `meta-1` 因日志不 up-to-date 被拒绝，集群正确但永久没有 leader。

这不是 Raft 安全缺陷，而是 weighted priority 语义与测试编排的组合。修正包含：

- `waitMetaRuntimeFollowerApplied` 增加 `status.LeaderID == want.NodeID`，避免“本地
  applied 水位相同”被当成已经重新加入；
- 在移除 replacement 之前，先经 replacement 提交新 journal 记录（真实写读），再等待
  重启成员的 `Applied` 前进；这保证它的 Raft tail 已经包含 replacement term 的 noop。

## 验证与门禁

- `TestMetaServingDrainExternalProcessLifecycle`：`-count=3` PASS（见上）。
- `TestServingDrainEndReleasesInactiveSelfLeader`：PASS 0.21s。
- 受影响包：`fs/cluster/authority`、`cmd/server` 全包，以及全仓 `go test ./...`、
  `go vet ./...`、pure-Go build 均记录在提交说明；本记录不重复未跑过的结果。

## 明确 OPEN

- follower drain：follower 本地 owner barrier + leader 转发协议仍未实现，继续 fail closed。
- 外部 supervisor 编排、跨物理机、物理掉电、24h retention、正式性能。
- 当前三进程是 weighted Authority；HashiCorp engine 与同一控制记录共用 FSM，但产品
  drain 生命周期尚未在 HashiCorp engine 的三进程 serving 上重放。
- 运维约束（weighted priority）：`Priority=0` 的 voter 可以投票但从不竞选。若它持有
  最新 tail、而唯一可竞选成员是 stale/停机的，集群在可竞选成员重新追上之前无法选主
  （且没有 leader 就没有复制来源，可能一直无法恢复）。滚动重启/leader 丢失的编排必须
  保证可竞选成员先真正 rejoin，再移除当前 leader；生产配置应至少保留两个可竞选成员。
