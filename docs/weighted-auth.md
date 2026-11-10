# Auth Raft 部署

`cpfs server init` 默认生成彼此独立的单节点 Meta/Auth Raft 组；单节点不提供主机容错。以下示例配置三个等权 Auth 成员，所有进程共用初始化一次生成的身份目录，各机器仅分发自己所需材料：

```bash
cpfs server init --directory ./credentials \
  --auth-raft-members 'auth-a@http://10.0.0.11:7430@1@100,auth-b@http://10.0.0.12:7430@1@80,auth-c@http://10.0.0.13:7430@1@60'
```

成员语法为 `ID@baseURL@weight@priority`，逗号分隔。`weight` 是真实投票份额，提交、读屏障和选举均要求存活权重严格大于总权重的一半。`priority` 仅调整选举等待时间，不能绕过日志新旧判断和多数派；较高优先级节点恢复后不会抢走稳定主节点。`priority=0` 可以投票但不参选；`weight=0,priority=0` 是不参与多数派的学习节点。修改固定成员/权重/优先级不是普通重启配置操作。

每组有独立的稳定 GroupID 和 discovery generation，每个物理成员有独立 AK/SK；Auth RPC 逻辑身份始终为 `auth`。`auth.json` 与第一个成员的 `auth-a.json` 是同一成员身份，不能把它们当成两个成员部署。各 Auth 配置包含相同的初始账号、命名空间及节点用途密钥，配置和传输需保持私密。不要逐机重新 init。

以 A 为例，把 `auth-a.json` 和 `auth-a.raft-bootstrap.db` 放在同一个私有配置目录，启动：

```bash
cpfs auth --cluster-config /data1/cpfs/credentials/auth-a.json \
  --host 10.0.0.11 --port 7430 --advertise http://10.0.0.11:7430 \
  --state /data1/cpfs/auth/state.db -gw http://10.0.0.11:7420
```

B/C 换成各自配置、地址和状态目录。默认 authority 目录为 state 路径加 `.authority`，包括完整应用日志和 Raft hard state。`/healthz` 只有当前多数派确认的已激活主节点才返回 200；跟随者仍提供固定身份认证的复制接口与 `/replicaz`。网关使用实时物理 ID、角色和 term 路由；租约发现不授权领导。需要经网关转发副本复制时，成员 baseURL 可使用对应物理服务的 Gateway 前缀，部署细节见[网关包说明](../fs/cluster/gateway/README.md)。

运行时会将一次性 `*.raft-bootstrap.db` 安装到自己的持久 authority 目录并消费源文件。以后正常重启保留完整 state/authority。丢失本机所有状态后，空盘先处于恢复态，不参与投票；必须由排除自身的存活加权多数派确认当前领导与提交前缀，追赶并持久应用完日志后才能恢复投票。若存活权重本就不足多数派，就保持关闭服务；单节点或某个权重超过一半的节点丢盘无法自动自证恢复。不能重新生成或复用初始投票材料绕过这个条件。

账号首条共识日志保存完整 typed seed，包含 namespace、资源策略、凭据、退休墓碑和撤销 feed。后续管理变更先经共识提交，再原子更新账号 DB 与内存快照。新盘可由完整日志重建这些状态。当前保留完整 WAL，不提供日志压缩或网络快照传输；应监测日志和撤销记录的磁盘增长。

少数派不能执行 Catalog、Lookup、管理写入或签新 STS。Auth 自身选举 term 与 Meta/Data 的 STS signing generation 分离，普通 Auth 切换不使既有票据立即失效；用户撤销的集群完成边界仍是 `--wait` 的节点持久 ACK，见[多用户与撤销](namespace-multiuser.md)。

严格灾备恢复继续要求新 signing epoch/incarnation，永久退休所有备份内用户 AK，并保留配额与审计；必须为用户创建全新 AK。服务/admin 的备份后撤销需从最新可信记录对账并轮换管理密钥。所有旧 Auth 必须停止并隔离，恢复副本使用同一可信完整 seed，不能把旧日志接到新组。Auth 网关注册以独立的 `consensus.generation` 区分新旧组，再以 Raft term 区分组内领导，避免新组低 term 被旧组的发现记录压住；STS signing epoch 继续只控制票据代数。

灾备时先停用并隔离原组全部投票成员。在离线管理机保留完整可信备份和原 Auth 身份，把原身份复制为更高 `auth_epoch`、不同 `incarnation` 的新配置。以下命令只创建新的私有配置，不打印密钥：

```bash
python3 - /data1/cpfs/credentials/auth-a.json /data1/cpfs/auth-new-signing.json <<'PY'
import json, os, secrets, sys
with open(sys.argv[1]) as source:
    config = json.load(source)
config["auth_epoch"] += 1
config["incarnation"] = secrets.token_urlsafe(24)
fd = os.open(sys.argv[2], os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
with os.fdopen(fd, "w") as target:
    json.dump(config, target, indent=2)
    target.write("\n")
    target.flush()
    os.fsync(target.fileno())
PY

cpfs auth raft-init --cluster-config /data1/cpfs/auth-new-signing.json \
  --out-dir /data1/cpfs/auth-recovered-credentials
```

`raft-init` 保留原账号配置、节点用途密钥、物理服务 AK/SK 和新 signing generation，生成新 GroupID、递增的 discovery generation 及各成员的一次性投票材料。它不读取或修改 native DB，不复制旧 authority/WAL。输出目录必须不存在，整目录原子发布。可选 `--members 'ID@baseURL@weight@priority,...'` 创建不同的离线新组，但每个 ID 必须已有独立物理服务 AK/SK；不能用它在线调整旧组权重或绕过多数派。

将新角色文件和对应的一次性投票材料分别送到 A/B/C，在每台机器从同一备份恢复全新 DB。以 A 为例：

```bash
cpfs auth backup restore --in /data1/cpfs/backup/auth.image \
  --cluster-config /data1/cpfs/auth-recovered-credentials/auth-a.json \
  --state /data1/cpfs/auth-recovered/state.db

cpfs auth --cluster-config /data1/cpfs/auth-recovered-credentials/auth-a.json \
  --host 10.0.0.11 --port 7430 --advertise http://10.0.0.11:7430 \
  --state /data1/cpfs/auth-recovered/state.db -gw http://10.0.0.11:7420
```

B/C 使用各自角色文件、监听地址和新的状态目录。所有恢复 DB 的 native marker 从0开始，旧来源序号保留为审计；首条 Raft seed 包含永久退休的用户 AK 和完整撤销 feed，之后空盘追赶也不会复活旧 AK。待 Meta/Data/Compute 协调安装新 signing generation 的持久门禁并确认后再恢复客户端流量；从最新可信记录核对服务/admin 身份、轮换管理密钥，并为用户创建全新 AK。详细恢复安全边界见[Auth 包说明](../fs/cluster/auth/README.md)。

`cpfs server raft-init` 提供离线 Meta 共识材料生成功能；恢复原卷时必须传入验证过的完整 `--journal`，把应用历史接入新组的初始 Raft WAL。省略该参数只生成空日志材料。可运行步骤见[Meta Raft 灾备恢复](weighted-meta-recovery.md)。

回归入口：

```bash
CGO_ENABLED=0 GOWORK=off go test ./cmd/... -run '^TestAuthRaft|^TestInit.*Raft|^TestInitExplicitWeighted|^TestRaftRecovery'
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/auth ./cmd/... -run 'TestReplicationSeed|TestQuorumBarrier|TestPhysicalReplica|TestAuthRaft|TestInit.*Raft|TestInitExplicitWeighted|TestRaftRecovery'
```

这组测试使用真实 HTTP/WebSocket，覆盖主节点停止后的自动接管、少数派拒绝账号读写和签票、恢复多数派、丢盘节点完整日志重建、严格灾备新组的退休记录重放，以及初始投票材料消费后的单节点拒绝重新投票。它不等同于跨物理机网络分区或生产吞吐测试。
