# 当前 HEAD 的真实 netns/iptables 网络隔离复跑（2026-12-08）

绑定：源码 `d5095796`（该提交只含文档；产品代码为 `5574fb4c`），
`bin/compactfs` SHA-256
`2beb76175cde9d83f0d55d0e458b223de63271e5c413ec713b988f898e456226`，
`CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .`。
两次运行都以 root 执行，工作根为
`/srv/compactfs-xfs/disk4/cpfs-goal-20261208`，没有写 `/data1`。

## Meta：veth/netns + iptables 真实分区

```text
CGO_ENABLED=0 GOWORK=off COMPACTFS_META_HASHICORP_IPTABLES_NETNS=1 \
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
CPFS_META_HASHICORP_PROCESS_WORK_ROOT=/srv/compactfs-xfs/disk4/cpfs-goal-20261208 \
go test ./cmd/server -run '^TestMetaHashiCorpIptablesNetworkIsolationNetNS$' \
  -count=1 -timeout 10m -v
```

结果：`--- PASS: TestMetaHashiCorpIptablesNetworkIsolationNetNS (7.96s)`，
日志 `/srv/compactfs-xfs/disk4/cpfs-goal-20261208/meta-iptables-netns-20261208.log`。

日志中的关键行：

- leader census `reachable=[0 1 2] active_ready_leaders=[1]`：三成员都可达时只承认
  一个 active-ready leader。
- replacement 后 census `reachable=[0 1] unreachable=map[2:excluded by replacement wait]`：
  被替换成员被显式排除而不是当作“零 leader”。
- 旧 leader 的 live stale 写被拒绝：错误为
  `volume: unavailable: Meta is not active quorum leader`，且
  `Last/Committed/Applied/HeadHash` 在替换前后不变（term 3 → term 4 由新 leader
  推进）。
- 暂停的 writer lease 在换 fence 后被 native admission 拒绝：`old_fence=3
  new_fence=4 term=4`，原对象 lookup、mapping/version、Authority namespace apply
  水位和正文都保持不变。
- 恢复后精确收敛：`last=50 committed=50 applied=50 head=c3175e89...`。

## Auth：产品 netns

```text
CGO_ENABLED=0 GOWORK=off COMPACTFS_AUTH_HASHICORP_PRODUCT_NETNS=1 \
CPFS_AUTH_HASHICORP_NETNS_BINARY=/root/compactfs/bin/compactfs \
CPFS_AUTH_HASHICORP_NETNS_WORK_ROOT=/srv/compactfs-xfs/disk4/cpfs-goal-20261208 \
go test ./cmd/auth -run '^TestAuthHashiCorpNetworkIsolationProductNetNS$' \
  -count=1 -timeout 10m -v
```

结果：`--- PASS: TestAuthHashiCorpNetworkIsolationProductNetNS (6.58s)`，
日志 `/srv/compactfs-xfs/disk4/cpfs-goal-20261208/auth-netns-product-20261208.log`。
关键行：被隔离的旧 Auth follower 在替换 leader 后仍停在
`Last:3 Committed:3 Applied:3 Term:2`，旧写被拒绝（
`metadata authority is not the active leader`），替换后 leader 推进到
`Last:4 Term:3`。

## 边界

- 仍是**同宿主** veth/netns + iptables（Meta）与同宿主 netns（Auth）的分区；
  不是跨物理机、不是真实交换机/链路故障，也不是物理掉电。
- Meta 与 Auth 各自验证本服务；没有同时隔离两个服务或做跨服务联合故障。
- 没有覆盖 started-rollback 的 target 停服、quarantine 或 Authority End。
- 这些结果只刷新“当前 HEAD 的网络隔离/多数派丢失与旧 writer 拒绝”证据，
  不改变任何协议、格式、确认边界或性能结论。

