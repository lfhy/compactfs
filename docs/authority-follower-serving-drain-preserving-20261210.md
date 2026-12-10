# 健康 follower 的 pre-serving drain

日期：2026-12-10

## 结论

`server drain begin --expect-node <member>` 现在可以定向一个健康、已应用且仍为
当前 voter 的 follower。目标成员没有发布中的 Files generation，因此不伪造 owner
barrier 或 quiesce evidence；leader 在验证目标精确 applied 状态和当前成员表后，通过
Authority consensus 写入 `version=2, phase=preserving` 的 per-member exclusion。该记录
不退出成员投票、复制或 quorum 参与，只阻止该成员在之后当选时发布 Files generation。

这项变更关闭了上一轮 review 中的 follower serving-drain 功能缺口。范围仍是同宿主
loopback 的真实多进程验证，不是跨物理机、物理掉电、24 小时或正式性能资格。

## 产品路径

1. CLI 先按 `--expect-node` 找到唯一成员 endpoint，并要求 leader 为 active stable
   leader，或 follower 为 `Ready && VotingReady && !Active && !Pending`、拥有当前
   leader/term 且 `Last >= Committed >= Applied`。
2. 对 follower，CLI 发送 `serving_drain.begin` 的 `follower=true` 请求；follower 使用
   自身精确 `Authority.Status()` 走已认证的 Meta-to-Meta forward，而不是静默改道
   leader。
3. leader 再次验证原请求、精确 leader ID/term、转发者 Meta service role、目标
   cluster/engine/epoch/incarnation、follower 健康条件、applied prefix，以及目标仍在
   当前 consensus membership 中。
4. Authority 通过共识写入只含目标 `NodeID` 的 `phase=preserving` drain。记录绑定目标
   的 term、consensus epoch、incarnation、applied cut 和 head hash，但不含 serving
   activation 或 Files evidence。
5. Files activation gate 把该记录视作该 member 的活动 drain。若目标稍后当选 leader，
   Raft voter 可以继续投票和复制，但 Files service 保持不发布，`/healthz` 为 503，
   客户端写/创建被拒绝，直到 operator 用精确 id/epoch End。

migration hold 下的 follower drain 尚未组合：CLI 在发生任何 mutation 前 fail closed；
retired serving leader 仍走已有 `begin_under_migration` 路径。

## 持久化与重启兼容

- 原 v1 serving drain 仍可严格解码；v2 begin 必须带 `serving` 或 `preserving` phase，
  command 与 drain 的版本必须一致。
- `preserving` 不能携带 serving activation 或 evidence；`serving` 仍要求非零 activation。
- 每次 begin 在写入 active bucket 的同一 bbolt 事务中写入 canonical drain 的
  SHA-256 history key。exact history 让 HashiCorp 重启重放较旧 begin 时能够证明它曾经
  应用；存在 history 但 exact 内容不匹配时 fail closed。
- 没有 history 的升级前数据库保留最后一个 end identity 兼容回退。该修复消除了真实
  HashiCorp 重启出现 `older serving drain begin is not durably present` 后的 FSM poison。
- snapshot header 的 JSON 形状通过 `omitempty` 扩展，active bucket 仍保持原 per-node
  key；history key 不参与 active 状态。该步不修改文件卷格式、chunk format 或 Data WAL。

## 实际验证

最终二进制：`bin/compactfs`，SHA-256
`f0d658d55490d393d40a6793a015ed661a66ec03de4c6f3ff440eb8fab793cbe`。

### 单元与包测试

```text
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority ./cmd/server -run ServingDrain -count=1
PASS  authority 4.985s, server 2.042s

CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/authority ./cmd/server -run ServingDrain -count=1
PASS  authority 6.119s, server 3.103s
```

覆盖 v1/v2 codec、preserving/serving phase 区分、snapshot round-trip、FSM history
replay、leader/follower strict CLI、forward 的精确 term/identity，以及 fake transport
负控。fake transport 只用于协议边界，不作为集群资格。

### weighted 三 Meta + 三 RF3 Data 真实进程

```text
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestMetaServingDrainFollowerExternalProcessLifecycle$' -count=3 -v

PASS 3.67s / 3.76s / 3.45s（包 10.890s）
```

真实产品 ELF 的流程包括：baseline 写读；定向健康 follower drain；leader 继续写读；
隔离第三个 Meta relay，使 leader 的新 journal commit 必须得到已 drain follower 的
acknowledgement；确认 record 在该 follower 上保留；恢复 relay；SIGKILL serving leader；
已 drain follower 以新 term 当选但 `/healthz` 503 且创建被拒绝；经未 drain 的 leader
执行精确 End；重新 activation；读回旧数据并写读新数据。

三个保留根：

```text
/srv/compactfs-xfs/disk4/compactfs-follower-drain-processes-2996017105
/srv/compactfs-xfs/disk4/compactfs-follower-drain-processes-3813410204
/srv/compactfs-xfs/disk4/compactfs-follower-drain-processes-1267712207
```

### HashiCorp 三 Meta + 三 RF3 Data 真实进程

同一真实生命周期测试在 HashiCorp engine 下启用 follower-target 分支：

```text
COMPACTFS_META_HASHICORP_DRAIN=1 \
CPFS_HASHICORP_DRAIN_FOLLOWER_TARGET=1 \
CPFS_META_HASHICORP_DRAIN_KEEP=1 \
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestMetaHashiCorpServingDrainExternalProcessLifecycle$' \
  -count=3 -v -timeout 12m

PASS 6.41s / 6.39s / 6.31s（包 19.113s）
```

每次 run 先定向一个未 serving 的 HashiCorp follower，验证 leader 视图只有该 follower
的 preserving record、serving leader 仍可写读，再执行普通 leader drain/replacement/
restart/SIGKILL/exact End 链。三个最终留证根：

```text
/srv/compactfs-xfs/disk4/compactfs-hashicorp-drain-processes-2697368862
/srv/compactfs-xfs/disk4/compactfs-hashicorp-drain-processes-3012177082
/srv/compactfs-xfs/disk4/compactfs-hashicorp-drain-processes-2227921096
```

## 边界

已取得的功能证据仅限：

- 本机 loopback 上真实产品进程、真实 mTLS/Raft 和三 RF3 Data；
- 两种 consensus engine 的三成员场景；
- SIGKILL 进程故障和 test relay 隔离，不包含宿主机网络命名空间/iptables 或跨机链路；
- 非 serving follower 的 preserving exclusion 与精确 End。

仍 OPEN：真实 `>3` / production `>4` 成员 follower-drain 生命周期、migration-hold 下
follower drain、K8s/operator、跨物理机、物理掉电与断电、24 小时驻留、HSM/远程审计，
以及正式性能资格。mixed-version rolling upgrade 未授权；该控制面变更必须在受控升级窗
内完成，不能让旧二进制解码 v2 控制记录。
