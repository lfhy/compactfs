# HashiCorp Authority serving drain 真实三进程生命周期（2026-12-09）

本记录把 W6 serving-drain 的控制面从 weighted Authority 扩到 **HashiCorp Raft 引擎的真实
三进程 serving 集群**。测试用真实产品 ELF（`CPFS_META_RESTART_BINARY`）启动三个
`--consensus-engine hashicorp-raft` Meta 与三个 RF3 Data，HashiCorp transport 使用
mTLS、显式 CA/cert/key、`127.0.0.1` server name 与逐成员 peer 证书 pin；Data 通过真实
`--meta-server` 注册。所有数据根、凭据、日志都在 `/srv/compactfs-xfs/disk4` 的隔离目录。

范围：**同宿主真实多进程 + 真实 HashiCorp FSM/transport**。它不是外部 supervisor
编排、跨物理机、物理掉电或正式性能/24h retention 资格。

## 测试入口

`cmd/server/hashicorp_serving_drain_process_linux_test.go`
`TestMetaHashiCorpServingDrainExternalProcessLifecycle`（opt-in）

```bash
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
COMPACTFS_META_HASHICORP_DRAIN=1 \
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
GOWORK=off go test ./cmd/server \
  -run '^TestMetaHashiCorpServingDrainExternalProcessLifecycle$' \
  -count=3 -v -timeout 20m
```

`CPFS_META_HASHICORP_DRAIN_KEEP=1` 保留测试根；`CPFS_META_HASHICORP_DRAIN_WORK_ROOT`
覆盖默认 `/srv/compactfs-xfs/disk4`。测试不依赖任何全局服务或 `/data1`。

## 时间线

1. 三 Meta（HashiCorp + mTLS/peer pin）+ 三 RF3 Data 启动；Data health 通过后等待
   serving leader，`term=2 activation=1`（HashiCorp bootstrap 从 term 2 开始）。
2. 通过真实产品 CLI `server drain begin` 在 leader 上执行：`Files.Quiesce` 内采样
   canonical `QuiesceProof`，drain 记录绑定 Authority 投票成员 `NodeID`、id、epoch=1、
   applied/head cut 与 evidence（proof `NodeID` 仍是稳定 gateway 身份 `meta`）。
3. drain 生效后新的客户端 admission 被确定拒绝（`EBUSY`/`ErrServingDrained`）；如果
   Dial 意外成功，测试要求 create 必须失败。
4. `SIGKILL` 原 serving leader；剩余两成员选出 replacement（`term=3`），它必须
   `Active && Ready` 且 `/healthz` 200 才能接受后续写读。
5. 原成员从**同一 durable 根**重启：它重新 apply 到 replacement 的 cut，`drain status`
   在本进程和 replacement 两侧都返回同一 node/id/epoch。
6. 为了证明重启成员真的重新跟随而不是只读本地旧盘，通过 replacement 提交一条新的
   journal 记录（写读新文件），并要求重启成员的 `last/applied` 推进到该 cut 之后。
7. `SIGKILL` replacement；剩两成员（重启的 drained 成员与从未 drain 的第三成员）在
   HashiCorp Raft 下自由竞选 `term=4`。测试明确允许两种合法结果：
   - **drained 成员当选**：它不得发布 Files，`/healthz` 在整个采样窗口内保持 503；
   - **未 drain 的 standby 成员当选**：它必须激活并 200，drained 成员作为 follower
     保持 503。
   两个存活成员同时宣称 leader 会被立即判失败；leader 的 `LeaderID` 必须等于自身。
8. 通过**当前 leader** 执行精确 `server drain end --node-id/--id/--epoch`（错配 node/id/
   epoch 会在提案前冲突）；`drains` 必须为空。
9. 结果分支：
   - drained 成员当选：精确 End 走 self-release 路径（无 `Active` 要求），activation
     重新发布 Files，health 恢复 200；随后经该成员写入并读回新文件，并读回 baseline 与
     第 6 步经 replacement 写入的 payload。
   - standby 成员当选：drained 成员是 standby follower，按设计不发布 Files generation，
     因此测试**不**声称它立即对外服务；改为断言它自己的 applied 状态中 drain 记录已被
     精确清除，且当选 leader 能写读新文件并读回 baseline/rejoin 数据。drained 成员重新
     当选后 activation 的路径由 self-elected 分支和 weighted 三进程门禁覆盖。

## 实测结果

同一次 `-count=3` 覆盖了两种合法选主结果：

| run | 初始 leader | replacement | term 4 当选 | 结果 |
| --- | --- | --- | --- | --- |
| 1 | meta-2 term 2 | meta-1 term 3 | meta-2（drained，self-elected） | health 503 → 精确 self End → 200 → 新写/读 + baseline/rejoin 读回 |
| 2 | meta-3 term 2 | meta-2 term 3 | meta-3（drained，self-elected） | 同上 |
| 3 | meta-1 term 2 | meta-2 term 3 | meta-3（standby 当选）；drained meta-1 为 follower | drained follower 的 applied drain 被清除；leader 200；新写/读 + baseline/rejoin 读回 |

`-count=3` PASS 6.74s / 7.56s / 5.61s，包级 `ok ... 19.920s`。每轮都验证：
drain 后 admission 拒绝、leader SIGKILL、replacement 选主、同根重启并 apply 新 journal、
第二次 SIGKILL、唯一合法 leader、精确 End、数据读回。

## 本步骤暴露但不属于缺陷的两个产品边界

1. **activation 先于本地 Files 发布**：Authority 的 activation 记录先进入 applied FSM
   状态，Meta 进程随后才完成 `openNamespaceServices` 与 `active.Store`。这个窗口里
   `Status.Active` 可能已为 true，而客户端仍收到 fail-closed 的
   `Meta service is initializing` / `Meta Files service is not published`、`/healthz`
   仍是 503。测试只对这两个确定的可重试错误做有界重试（20s/30s 收敛），其他错误立即失败。
   这不是“放行”，窗口内产品继续保持拒绝服务。
2. **standby follower 不发布 Files generation**：只有当前 serving leader 发布 Files；
   follower 在未当选前保持 503 是设计行为。因此测试不会把“drained follower 在 End 后
   仍 503”误判成失败；该分支只证明复制记录被清除和 leader 正常服务。

## OPEN

- 外部 supervisor/operator 真正执行 stop/restart（当前由测试进程 SIGKILL）；
- follower drain 的 barrier + leader 转发协议（`BeginServingDrain` 仍 leader-self only）；
- 跨物理机、物理掉电、24h retention、正式性能资格；
- HashiCorp 引擎下 >3 成员/动态成员变更与 serving drain 组合。

