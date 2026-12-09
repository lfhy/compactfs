# 分区期间 HashiCorp 成员变更（netns/iptables，2026-12-10）

`TestMetaHashiCorpMembershipIptablesNetNS` 把真实产品 ELF 的四个 Meta 进程分别
放进四个 Linux network namespace，三个 RF3 Data 运行在主机 bridge 地址上。
四个 Meta 的 HTTP 端口共享同一端口但 IP 不同，HashiCorp Raft 端口各自独立；
iptables 只 DROP 相互的 Raft 端口，HTTP `/replicaz` 与 `/healthz` 保持可达，
因此这是传输层分区，不是进程退出或 HTTP 故障。

## 流程与断言

1. 三个 bootstrap voter 初始化，meta-4 以 `--hashicorp-join-existing` 启动；
   初始 committed membership 必须是 3。
2. 选一个非 leader 的 bootstrap follower，按 netns 双向 DROP 其 Raft 端口。
   此时 leader + 另一个 follower 仍可提交：
   - `authority.membership.add` 成功把 meta-4 加入，committed membership 变为 4；
   - 被隔离 follower 的 `Last/Committed/Applied/HeadHash` 全部不前进；
   - 对被隔离 follower 的 `authority.membership.config` 返回
     `not active quorum leader`（控制 RPC 只由 active quorum leader 服务）；
   - 集群仍能写入并逐字节读回新文件。
3. 恢复该 follower 后，不再重启进程，其 applied cut 追上 leader，证明它收到了
   四 voter 的配置日志条目。
4. 生成 membership plan revision 2，省略一个既非 leader、也非 meta-0 的
   bootstrap voter；在三名 survivor 上通过在线 admin RPC 安装该 plan。
5. 隔离将被移除的 voter 的 Raft 端口，然后从当前 leader 执行
   `authority.membership.remove`：
   - committed membership 变为 3，且被移除成员不再出现；
   - 被隔离进程不能成为 leader，applied cut 不前进；
   - survivor 集合继续写入并读回新文件。
6. 用 revision 2 的 plan 再次对已移除成员调用 `authority.membership.add`，
   必须 fail closed：`member is not in the plan`，committed membership 保持 3。
7. 操作员显式停掉已移除进程（避免其陈旧 term 干扰 survivor），之后 survivor
   重新选出 active/ready leader，membership 仍为 3，再次 add 仍 fail closed，
   最终写入逐字节读回。

真实运行的 leader 可能在步骤间变化；测试在 AddVoter/恢复后与 plan 安装后都
重新做 leader census，并要求删除目标不是当前 leader。

## 命令与结果

```bash
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
COMPACTFS_META_HASHICORP_MEMBERSHIP_IPTABLES_NETNS=1 \
CPFS_META_HASHICORP_MEMBERSHIP_NETNS_WORK_ROOT=/srv/compactfs-xfs/disk4/<isolated> \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestMetaHashiCorpMembershipIptablesNetNS$' -count=5 -timeout=20m
```

两轮 `-count=5` PASS：17.802s 与 16.789s（10/10 子运行）。focused race：

```bash
CGO_ENABLED=1 GOWORK=off go test -race ./cmd/server \
  -run '^TestMetaHashiCorpMembershipIptablesNetNS$' -count=2 -timeout=20m
```

PASS 7.936s（race 只覆盖测试 harness；产品子进程不是 race 构建）。
留证运行 PASS 3.29s，产品 ELF
`fd28cbc5e70fd28c51c937974f95a2a4e62907852c33005866d921676365c26f`，
保留根
`/srv/compactfs-xfs/disk4/membership-netns-evidence-1796851584/compactfs-hashicorp-membership-netns-1984147629`
（含四个 Meta/三个 Data 日志、credentials、TLS 与 membership plan）。

## 边界

这是同宿主 netns/veth/iptables 的真实端口 DROP 与真实四/三进程组合，不是跨物理
机、长/部分分区、物理掉电或正式性能资格。被移除进程由操作员显式停止；没有证明
“已移除但仍运行的旧 term 进程可以长期安全共存”，也没有 K8s/operator drain、
24h soak 或跨机 catch-up。测试只新增测试代码，未改变 RPC、wire、卷格式、Sync、
RF3、Lease/Fencing 或 CAS。

