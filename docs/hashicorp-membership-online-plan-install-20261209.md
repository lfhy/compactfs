# HashiCorp 在线 membership plan 安装（2026-12-09）

本记录新增一个独立能力：运行中的 HashiCorp Raft 节点可通过 admin RPC 安装下一版
membership plan，无需重启进程。plan 仍只授权成员变更；实际 voter 增删继续由 Raft
configuration log 提交。

## 实现

- `utils/hashicorpraft.Node.InstallMembershipPlan(ctx, plan)`：
  - 校验 plan 属于本 cluster/group、bootstrap digest 与 `Options.Members` 精确相等、
    本地 NodeID/advertise 在目标 voter 集内；
  - 只接受当前 live plan 的直接后继（revision + 1、previous digest 和 previous
    members 精确匹配）；
  - 用与启动时相同的 `SecureTransport.Validate` 校验完整 pin 表和本地证书；
  - 先原子发布并 fsync `membership-plan.json`，再替换 authenticated transport 的
    peer id/address/pin 路由表，最后替换运行中 configuration-log 的 plan 授权；
  - 同一 plan 重试幂等；plan 文件与 live plan 不一致时 fail closed。
- `authority.membership.plan` admin-only RPC：**只改 contacted 进程的本地 plan**，
  因此不要求 active quorum leader；调用方必须在 AddVoter/RemoveServer 前对每个现有
  voter 都成功安装同一 revision。该 RPC 不替代 Raft 配置日志，也没有跨节点隐式重试。
- `SecureTransport` 的 peer 映射改为受 per-stream RWMutex 保护的原子表替换；TLS
  证书本身不重载，已有成员证书轮换仍需重启/新证书，未在本记录内。
- `HashiCorpMembershipPlan` 现在读取运行中 node 的 live plan；未运行时保留启动配置。

## 真实四进程产品证据

命令：

```bash
root=$(mktemp -d /srv/compactfs-xfs/disk4/mw-membership-online-XXXXXX)
COMPACTFS_META_HASHICORP_MEMBERSHIP_PROCESS=1 \
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
CPFS_META_HASHICORP_MEMBERSHIP_WORK_ROOT=$root \
CPFS_META_HASHICORP_MEMBERSHIP_KEEP=1 \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestMetaHashiCorpMembershipRealProcess$' -count=1 -v -timeout 10m
```

结果：单次 `PASS 5.72s`（root
`/srv/compactfs-xfs/disk4/mw-membership-online-KQz8vw/compactfs-hashicorp-membership-417678029`），
随后 `-count=3` 独立根
`/srv/compactfs-xfs/disk4/mw-membership-online3-EeiskR/` 三次分别
`PASS 4.61s / 4.29s / 4.30s`（包总计 13.226s）。产品 ELF SHA-256 均为
`534a98d4f3e79f40d741a96fbaa06b107c93d58e263e17dafb86ac1d1bb16044`。

真实四 Meta + 三 RF3 Data：

1. plan revision 1 bootstrap 三 voter，meta-4 以 join-existing 空目录等待；
2. `authority.membership.add` 由 Raft configuration log 把 meta-4 加为 voter，读回
   4 voters，写入并读回 32 KiB；
3. CLI 生成 plan revision 2（去掉 meta-3），**不重启任何进程**，通过
   `authority.membership.plan` 分别在 meta-1/meta-2/meta-4 上安装，响应均为 revision 2、
   3 个目标成员、plan digest 精确匹配；
4. 当时 meta-3 是 active leader，先停止 meta-3，再由 meta-1 提交
   `authority.membership.remove`，读回 3 voters；这证明 plan 只是授权，真正的删除仍由
   Raft configuration log 提交；
5. 删除后写读 32 KiB；SIGKILL 当前 leader meta-1，meta-3 replacement 选举成功，继续
   写读 32 KiB；重启旧 leader 后追平，最终配置仍为 3 voters。

第一次产品尝试保留为失败负例：在 follower 上调用 `authority.membership.plan` 被通用
`authority.Check` 以 `Meta is not active quorum leader` 拒绝。修复只把该本地 plan RPC
从 leader-only gate 中分流，admin 角色校验和 engine 本地 plan 链校验均保留。

## 边界

同宿主 loopback 真实多进程。不是跨物理机、物理掉电、24h retention、生产 supervisor、
双人审批/审计或正式性能资格。未覆盖新成员加入后的 operator snapshot/restore、
已有成员证书热轮换、plan 安装与 AddVoter 的跨节点事务性（需要 operator 对每个 voter
重试到成功）。这些仍为 OPEN。

