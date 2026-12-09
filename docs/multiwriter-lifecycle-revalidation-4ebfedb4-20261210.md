# Multi-Writer 生命周期复验：HashiCorp 审批组合与四成员 started-rollback（2026-12-10）

## 结论与范围

在 clean `4ebfedb4` 上重新构建产品 ELF 并复跑两条真实多进程生命周期：

- HashiCorp 四 Meta + 三 RF3 Data、`--membership-approval=required`、逐 Meta 审计：
  `TestMetaHashiCorpMembershipRealProcess` **PASS 11.20s**。
- 四成员 migrated HashiCorp started-rollback（AddVoter → 冷重启 → control-only →
  quarantine → `closed` → post-closed serving）：
  `TestMetaMigratedHashiCorpStartedRollbackProcesses` **PASS 11.06s**。

两者都是**同宿主 loopback** 的多进程测试。它们证明当前源码上的协议、审批、审计、
围栏、成员变更和回滚编排可执行；**不是**跨物理机、物理掉电、K8s/operator 或正式
性能资格。生产 Meta/Auth 默认仍是 weighted；HashiCorp engine 未成为默认。

## 构建与证据

```bash
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
sha256sum bin/compactfs
# 614395c38d266407f9e5fa6be8796c832590f8df9aec45675b33430c9b5f30bf
```

- 源码 HEAD：`4ebfedb4deeb4e442429d69baa268ec5a1c41e29`，工作树干净。
- 产品 ELF SHA-256：`614395c38d266407f9e5fa6be8796c832590f8df9aec45675b33430c9b5f30bf`。
- 测试执行的原始日志保留在 `/srv/compactfs-xfs/disk4/`；
  成员/回滚证据根按测试自身的保留策略处理，见下。

## HashiCorp 审批组合生命周期

```bash
COMPACTFS_META_HASHICORP_MEMBERSHIP_PROCESS=1 \
CPFS_META_MEMBERSHIP_APPROVAL=1 \
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
CPFS_META_HASHICORP_MEMBERSHIP_WORK_ROOT=/srv/compactfs-xfs/disk4 \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestMetaHashiCorpMembershipRealProcess$' \
  -count=1 -v -timeout 10m
```

结果：`--- PASS: TestMetaHashiCorpMembershipRealProcess (11.20s)`，
包级 `ok github.com/lfhy/compactfs/cmd/server 11.220s`，退出码 0。

链内覆盖：

- 真实四 Meta（HashiCorp Raft、mTLS peer pins）+ 三 RF3 Data，全部产品 ELF 子进程。
- membership plan r1 bootstrap → 在线 AddVoter `meta-4`。
- 高风险成员/证书变更在 `--membership-approval=required` 下由两个不同 admin
  principal 审批，第二个签发一次性 token；换主后旧 token 被 replacement 拒绝，
  被 SIGKILL 进程同根重启追平后旧 token 仍被拒绝。
- 每 Meta `--audit-log`：handler 前 fsync `begin/allowed`，handler 后 fsync
  `end/ok|error`。
- direct writer lease 跨 leader SIGKILL 的 fencing、旧 session/publish 拒绝、
  replacement 授予新 fence 后写读回。
- 在线 plan r2 与 `RemoveServer`、v2 证书 plan r3/r4 的逐进程轮换。
- 证书轮换后的又一轮 leader SIGKILL 与原成员重启追平。

审计计数（`end/ok`）：

```text
authority.membership.add:1
authority.membership.approve:30
authority.membership.certificate:3
authority.membership.plan:9
authority.membership.remove:1
writerlease.list:4
```

证据根（测试运行期间）：

`/srv/compactfs-xfs/disk4/compactfs-hashicorp-membership-2273071833/`

测试成功结束后该临时成员树被清理；同目录保留原始日志
`/srv/compactfs-xfs/disk4/hashicorp-membership-4ebfedb4-approval.log`。
如果需要长期保留成员树，应在后续运行前显式设置测试的 KEEP 约定；本轮未设置，
因此不把已清理目录当作可复查证据根，只以日志和本记录为准。

## 四成员 started-rollback

```bash
mkdir -p /srv/compactfs-xfs/disk4/mw-revalidation-4ebfedb4
COMPACTFS_META_MIGRATED_STARTED_ROLLBACK=1 \
COMPACTFS_META_FIRST_START_SERVING_ROOT=/srv/compactfs-xfs/disk4/mw-revalidation-4ebfedb4 \
CPFS_META_ROLLOUT_PRODUCT_BINARY=/root/compactfs/bin/compactfs \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestMetaMigratedHashiCorpStartedRollbackProcesses$' \
  -count=1 -v -timeout 20m
```

结果：`--- PASS: TestMetaMigratedHashiCorpStartedRollbackProcesses (11.06s)`，
退出码 0。

第一次调用在 0.00s 失败，原因是测试要求
`COMPACTFS_META_FIRST_START_SERVING_ROOT` 必须是**已存在的** disk4 隔离目录，
而该目录尚未创建（`lstat ... no such file or directory`）。这是测试的
证据根前置条件，不是产品缺陷；创建目录后同一命令通过。

链内覆盖：

- 真实 migrated 三成员 HashiCorp target 在线 AddVoter `meta-4`：
  warm add `456.751773ms`、四进程冷重启 `1.465373591s`，effective
  members=`meta-1..meta-4`，cold leader=`meta-2`。
- prepare/fence/begin（cut 48）、真实 target-stop RPC 与 owner proof。
- 两次 coordinator SIGKILL 窗口：一个 stopped marker 的场景、以及三个 marker
  但 proof 之前的场景。
- 四个 whole-root control copies、四个 control-only 进程，选出 `meta-2 term=5`。
- control-bound quarantine 把四个 stopped root 移到 quarantine 路径。
- control-bound End 达到 `closed`（leader=`meta-2 term=4` checkpoint=`closed`）。
- 从 control roots 恢复 full four-member Meta serving：`meta-4 term=6`，cut 51。
- exact fence clear；pre-cut 文件读回；16 KiB 新写成功；ended operation token
  `6a21ad91301ae2ff82be679a3afc67bd5bb53fa8b0929b408630e89892d829b6` 不存在。
- 回滚 evidence 文件：
  `.../meta-first-start-serving-1784009100/migrated-addvoter-started-rollback-evidence.json`。

保留证据根：

`/srv/compactfs-xfs/disk4/mw-revalidation-4ebfedb4/meta-first-start-serving-1784009100/`

原始日志：

`/srv/compactfs-xfs/disk4/migrated-started-rollback-4ebfedb4.log`

## 仍然 OPEN

- HashiCorp engine 生产默认切换与 offline migration executor/rollback 的生产变更级演练。
- 跨物理机、物理掉电、24h 保留、K8s/operator、HSM/KMS、远程/防篡改审计。
- started-rollback >4 成员与统一 operator-drain 编排。
- 正式性能资格。

本记录不改变上述任何边界，也不把同宿主 loopback 结果升级为生产就绪声明。
