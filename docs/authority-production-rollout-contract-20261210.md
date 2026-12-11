# Authority 生产 rollout operator contract（2026-12-10）

本契约把已经实现的 operator 门禁、drain 生命周期与离线回滚路径收敛为一份可执行清单。
它不是生产资格：现有证据全部来自同宿主 loopback、本机 netns/iptables、systemd 测试
supervisor 与 SIGKILL；跨物理机、物理掉电、24h、K8s/operator、HSM/KMS 与远程审计
仍未验证。生产默认 engine 仍是 `weighted-raft`，HashiCorp 必须显式 opt-in。

## 0. 前置条件（任一不满足即停止）

- 每个 Meta 成员的 Authority NodeID、control endpoint、证书 pin 与 supervisor 归属
  已登记；`server drain preflight --expect-members` 的集合与登记表一致。
- 集群处于同一 `ClusterID`，恰一个 active stable leader；没有未声明的 active drain。
- 已确认外部监督者能停止/重启单个成员，且重启不会自动恢复已 drain 的服务。
- 备份与回滚产物（migration manifest、target cut、reverse quarantine 根）位于隔离
  disk2/disk4 目录；不得写入或清理 `/data1` 活负载。

## 1. 切换前 preflight

```bash
compactfs server drain preflight \
  --cluster-config /etc/compactfs/admin.json \
  --expect-engine weighted-raft \
  --expect-members meta-1,meta-2,meta-3
```

必须得到 `decision=go`。HashiCorp 目标侧另跑：

Preflight 的 `go` 现在必须包含唯一候选 leader 上的 fresh quorum read：产品通过
`authority.serving_drain.status_quorum` 在 `ViewBarrier` 内复核 NodeID、ClusterID、
incarnation、epoch、engine、term、Ready/Active、无 Pending 和 stable applied cut。
RPC 失败、旧 member 不支持该 method、候选 leader 不唯一或身份/term 漂移都是
`no-go`，不得退回 contacted process 的本地 `status`。该检查仍不证明跨物理机可达性、
真实分区或掉电。见 [record](serving-drain-quorum-preflight-20261211.md)。

```bash
compactfs server migration-authority-target-status \
  --target-manifest /srv/.../target.json \
  --endpoints /srv/.../endpoints.json \
  --admin-config /etc/compactfs/admin.json \
  --authority-service meta --require-active
```

任一步 `no-go`、`ErrNotReady` 或 transport 错误都停止 rollout；不要用重试掩盖状态。
HashiCorp opt-in 还会在命令层加载 canonical membership plan，并要求
`join_existing` 同时携带 plan 和原始静态 bootstrap 集；plan 的
cluster/group/bootstrap digest/本地 advertise/join 角色必须一致，否则在监听或
Authority 发布前失败。该检查只提前暴露确定错误，不替代上述 preflight 或跨机部署门禁。

## 2. 滚动 drain（当前能力边界）

当前支持 serving leader 自停，以及健康 follower 的 pre-serving exclusion。普通
active 集群先按成员执行：

```bash
compactfs server drain begin --cluster-config ... --expect-node meta-1
compactfs server drain status --cluster-config ...
# supervisor 停止并重启该成员；重启后 /healthz 必须保持 503
compactfs server drain end --cluster-config ... \
  --node-id meta-1 --id <status 中的 id> --epoch <status 中的 epoch>
# 观察 activation 恢复、/healthz 200，再做一次 fresh write/readback
```

- `--expect-node` 防止把 follower 目标静默改道成 leader。
- `status` 是 contacted 进程的 applied 视图；不确定是否已 apply 时查 status，
  不得盲目重放 begin。
- `--expect-node` 指向健康 applied voter follower 时，由其转发自身 Authority status，
  稳定 leader 复核 exact term/cluster/engine/epoch/applied/membership 后提交 v2
  `phase=preserving`；该成员仍投票/复制，但后续当选不得发布 Files，直到 exact End。
- migration-hold（`Active=false` + exact hold）下也可定向 follower。开始必须使用
  `--expect-node`、`--migration-id` 与 `--token`；follower 先验证自己的 applied
  hold，再由 leader 独立验证同一个 hold、非 active 稳定 cut、target voter 与
  applied prefix。记录仍为 v2 `phase=preserving`，不会激活 serving。
- hold-aware End 使用 `--migration-id` 与 `--token`：

  ```bash
  compactfs server drain end --cluster-config ... \
    --node-id meta-2 --id <status id> --epoch <status epoch> \
    --migration-id <id> --token <token>
  ```

  它只删除 exact record，不删除 fence/token，也不重新激活。释放 migration hold
  不清除 drain；应在 hold End 前释放全部成员记录，或在精确重新激活后使用普通
  exact End。transport 不确定时先查 `status`，不得盲目重放。

## 3. 引擎切换与 started-rollback

- fresh root-set 的 `prepare` 若在部分 destination 已发布后中断，可用同一 source、
  target 和 destination map 重试。实现只采纳 source cut/target digest 精确匹配且无
  `authority.db` 的 destination 或 deterministic staging root，并补齐缺失成员；
  destination 与 staging 同时存在、stage 漂移或 source 变化必须保留现场并停止。
- 使用 `server migration-rollout step` 的显式 destination engine/version、完整性
  evidence 与 quarantine 根；任何缺字段、digest 漂移或 phase 不匹配都在外部 stop/fence
  之前 fail closed。
- started-rollback 依次执行 owner proof、target stop + proof、每个成员 control-root
  复制、control-only 选主、quarantine、exact End `closed`；原 weighted source 全程
  stopped/fenced，禁止隐式启回。
- 每一步的 artifact digest、cut、fence token 与 End 结果必须留档；失败保留部分产物，
  不手工修补后继续。

## 4. 回滚

- 唯一已实现的离线返回路径是 reverse migration：
  `server migration-authority-reverse prepare`（stopped HashiCorp cut → 新 weighted
  identity/Raft + v2 manifest）→ `server migration-authority-reverse replay-native`
  → 真实 weighted serving 与逐字节读回；`rollback` 只做一次 quarantine rename。
- 原 weighted source 不能直接恢复：target cut 之后的写会静默丢失。若要显式 resume，
  必须先证明 cut 后零写并有叶子放置断言；当前没有该证明。
- prepare 失败或进程 SIGKILL 时 destination 必须保持未发布，blind retry 必须失败关闭；
  先运行产品 `server migration-authority recover-staging --staging-quarantine <absent-path>`
  把 incomplete 或 exact-validation-failing 的 deterministic staging 归档，再重试同一 prepare。
  有效 complete staging 必须交给正常 prepare，不能被归档；重叠路径、symlink、已存在 archive
  或 destination 已存在都停止现场处理。该动作只重命名并同步父目录，不删除 residue、
  不发布 destination，也不授权 serving。

## 5. 失败关闭规则

- preflight/drain/target-status 任一 `no-go`：停止，不改默认 engine。
- begin 的 ACK 丢失：先 `status`，确认 applied 后再决定；不得第二次 begin。
- drain 后重启仍 503：不要清 fence、不要手工删 drain 记录；按 exact End 或保留现场。
- migration/reverse 的 digest、cut、domain watermark 任一不一致：fail closed，保留
  quarantine 与原始 source。
- root-set `prepare` 被 SIGKILL 后先检查 destination/staging；同一命令可补齐 exact
  partial set，但 destination 与 staging 并存、stage 内容漂移或 source cut 改变时不得
  删除任一侧，必须保留现场。该重试只闭合单目录发布前缀，不是跨目录事务。
- 生产默认切换、跨机、物理掉电与 24h 结论不在本契约内；缺少这些证据时不得宣称
  Multi-Writer 生产完成。

## 6. 已实现门禁的源码与证据

- HashiCorp opt-in bootstrap/plan preflight：
  [implementation record](authority-hashicorp-bootstrap-preflight-20261210.md)
- `server drain begin --expect-node`：[实现记录](authority-serving-drain-expect-node-20261210.md)
- `server drain preflight`：[实现记录](authority-serving-drain-preflight-20261210.md)
- serving drain 控制记录与三进程生命周期：
  [control record](authority-serving-drain-control-20261209.md)、
  [three-process](authority-serving-drain-three-process-20261209.md)、
  [HashiCorp three-process](authority-hashicorp-serving-drain-three-process-20261209.md)
- migration-hold follower begin/end：
  [implementation and real lifecycle](authority-serving-drain-under-migration-follower-20261210.md)
- started-rollback 与 reverse：
  [single lifecycle](started-rollback-reverse-lifecycle-20261210.md)、
  [reverse CLI](authority-hashicorp-reverse-cli-20261210.md)、
  [reverse genesis](authority-hashicorp-reverse-genesis-20261210.md)
- 网络隔离/多数派丢失：`multiwriter-membership-partition-netns-20261210.md` 与
  `multiwriter-acceptance-matrix.md` 中的 netns/veth/iptables 行。
