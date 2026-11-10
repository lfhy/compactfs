# Meta Raft 灾备恢复

Raft 运行目录保留完整应用日志和 Raft WAL。少数派没有读写授权；单个空盘节点应从存活加权多数派追赶，不重新生成投票材料。以下流程用于原组已经无法恢复多数派、必须从协调备份建立新组的情况。恢复前停止并隔离原组全部投票成员，以及旧客户端写入者。

先按[协调备份说明](distributed-runtime.md)准备可信 manifest、至少三个 Data member 和独立备份 backend。恢复仍会验证三个镜像的序号、所有实际引用的 Data 对象、长度和 XXH3-128，并保留原日志链及必要的 placement 清理记录。新 epoch 必须高于备份和现存门禁，incarnation 必须与原代数不同。例如：

```bash
cpfs server backup restore --backend /data1/cpfs-independent-backups \
  --prefix cluster/backups --key MANIFEST_KEY \
  --cluster-config /data1/cpfs/credentials/meta-a.json \
  --members /data1/cpfs/recover/data-members.json \
  --directory /data1/cpfs/recover/verified-images \
  --output-config /data1/cpfs/recover/meta-source.json \
  --node-id offline-a --peer-node-id offline-b --role leader \
  --new-epoch 2 --new-incarnation meta-recovery-20261109

cpfs server raft-init \
  --cluster-config /data1/cpfs/recover/meta-source.json \
  --journal /data1/cpfs/recover/verified-images/authority/authority.db \
  --out-dir /data1/cpfs/recover/meta-credentials
```

`offline-a/offline-b` 只是离线恢复日志的身份，不产生在线投票成员。输出的 Meta 配置保留原固定物理成员、各成员 AK/SK、NodeKeys 和新 signing generation。`raft-init` 再生成新 GroupID、递增的 `consensus.generation` 及每个成员的一次性投票文件。发现 generation 与 Raft term 用于拒绝旧组路由回退，STS epoch/incarnation 用于 Data 授权，不能互相替代。

`--journal` 必须是稳定、完整且与输入配置的 ClusterID/epoch/incarnation 一致的 authority 镜像。初始化逐条验证应用 hash 链，将全部 commit/abort 序号转入新 Raft WAL，最后才持久提交水位；abort 保留 hash 链但不修改 native 数据。构建过程按有界批次写盘，各成员串行生成，整套私有材料在完成后原子发布到不存在的目录。输入 DB、备份和原配置均保持原样。

将每个成员自己的 JSON 和对应 `*.raft-bootstrap.db` 分发到其私有配置目录。在各机器选择全新 native/authority 路径启动，无需复制验证目录中的 native DB。以 A 为例：

```bash
cpfs server meta -c /data1/cpfs/storage.toml \
  --cluster-config /data1/cpfs/recover/meta-credentials/meta-a.json \
  --listen 10.0.0.11:7410 --advertise http://10.0.0.11:7410 \
  --metadata /data1/cpfs/meta-recovered/namespace.db \
  --cluster-index /data1/cpfs/meta-recovered/placement.db \
  --authority-directory /data1/cpfs/meta-recovered/authority \
  --external-auth=true --auth-server http://10.0.0.11:7420 \
  -gw http://10.0.0.11:7420
```

B/C 使用各自角色文件和配置中的 endpoint。新 Raft WAL 包含全部历史，启动先重建 namespace、placement 和各域持久 marker，再选主；只有新的多数派确认与 Data/Compute 新代数门禁 ACK 后才开放文件服务。恢复后副本再次全盘丢失，可由存活多数派复制同一完整 WAL 重建。

外置 Auth 必须已按同一新 signing generation 恢复。当前可运行流程见[Auth 严格灾备与 raft-init](weighted-auth.md)：旧 Auth 全部隔离，从同一可信备份严格恢复并建立新组，备份内用户 AK 永久退休，需发放新 AK。不能把改过 signing generation 的 JSON 接回旧 Auth Raft WAL。管理/服务身份在备份之后的撤销仍须从最新可信记录核对，并轮换管理密钥。

恢复镜像中的备份保护也会随完整日志重建。恢复运行后按[备份保护操作说明](distributed-operations.md)显式 `server backup protect --key MANIFEST_KEY`，将可信 manifest 重新关联到恢复的 ProtectionID；在此之前未知发布状态保持保护。当前 Raft 模式拒绝在线 GC，不能在恢复启动命令中添加 `--maintenance-gc`；repair/rebalance 与备份保护对账可用。

单空间恢复先保留当前全部三库，只把选中空间回退到其备份。以下命令使用单空间 manifest，保留其他空间当前数据及完整 WAL，再通过相同的 genesis 流程建立新组：

```bash
cpfs server namespace-backup restore --backend /data1/cpfs-independent-backups \
  --prefix cluster/backups --key NAMESPACE_MANIFEST_KEY \
  --cluster-config /data1/cpfs/credentials/meta-a.json \
  --members /data1/cpfs/recover/data-members.json \
  --current-directory /data1/cpfs/meta-stopped \
  --directory /data1/cpfs/recover/verified-namespace \
  --output-config /data1/cpfs/recover/namespace-source.json \
  --node-id offline-a --peer-node-id offline-b \
  --new-epoch 2 --new-incarnation namespace-recovery-20261109

cpfs server raft-init \
  --cluster-config /data1/cpfs/recover/namespace-source.json \
  --journal /data1/cpfs/recover/verified-namespace/authority/authority.db \
  --out-dir /data1/cpfs/recover/namespace-meta-credentials
```

`--current-directory` 是停止后的当前一致状态，路径分别为 `namespace.db`、`placement.db` 和 `authority/authority.db`；可用对应 `--current-namespace/--current-placement/--current-authority` 指定实际位置。恢复只追加选中空间的确定替换记录，不回退其他空间或已发布的备份保护根。后续使用新配置和各成员的投票材料启动全新路径，与整卷恢复相同。

省略 `--journal` 的 `server raft-init` 只生成空日志新组材料，适合新空卷；它不包含原卷元数据。`--members` 只能在全部旧投票成员已隔离的离线新组中指定已有物理身份，不能作为在线成员变更。不要通过复用一次性投票材料绕过丢盘恢复的多数派确认。

回归使用真实 HTTP 复制、namespace/placement native DB，覆盖新 epoch 的旧日志重放、恢复后写入、全盘丢失追赶和自动切主：

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority ./cmd/... \
  -run 'TestWeightedGenesis|TestMetaRaftInit|TestMetaRaft.*BackupRestoreGenesis|TestRecoveryClusterConfig'
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/authority ./cmd/... \
  -run 'TestWeightedGenesis|TestMetaRaftInit|TestMetaRaft.*BackupRestoreGenesis|TestRecoveryClusterConfig'
```

这些回归不等于跨物理机分区或恢复吞吐测试。
