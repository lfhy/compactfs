# 集群备份与单空间恢复

公开包 `github.com/lfhy/compactfs/fs/cluster/backup` 实现协调捕获与离线恢复。

完整备份使用 manifest v1/v2，单空间备份使用 v3。两者均把镜像与不可变对象根写入独立 Local/S3 backend，manifest 最后发布；GC 的持久保护根必须与备份创建/保留操作协调。`Header.Scope` 非空时只有该空间的逻辑 namespace 和筛选 placement 镜像，不包含其他租户数据或可回放全局旧状态的 authority 镜像。`Store.List` 可发现两类备份，保留数分别计算。

`Store.CreateNamespace(ctx, coordinatedSource, namespaceID)` 复用完整备份的 quiesce、backend drain 与统一 authority barrier，在捕获后的私有镜像上筛选目标空间。每个引用必须在该空间的 placement 中有完全匹配的 descriptor。历史和未知空间内扩展记录都会保留，原始 AK/SK 不属于这些文件元数据镜像。

```bash
cpfs server namespace-backup create -gw http://127.0.0.1:7420 \
  --cluster-config ./admin.json --namespace team-a --backend /backup/cpfs
cpfs server namespace-backup list --all --backend /backup/cpfs
```

恢复前停止全部 Meta 和文件导出，并隔离旧主；以停止后的当前三库为基底，不能把某个旧全库备份当作“只恢复一个空间”。当前库可以由 `--current-directory` 指定（`namespace.db`、`placement.db`、`authority/authority.db`），或分别使用 `--current-namespace`、`--current-placement`、`--current-authority` 指定实际路径。

```bash
cpfs server namespace-backup restore --backend /backup/cpfs --key MANIFEST_KEY \
  --cluster-config ./current-meta-a.json --current-directory /srv/cpfs/current \
  --directory /srv/cpfs/restored --members ./data-members.json \
  --node-id meta-a --peer-node-id meta-b --output-config ./restored-meta-a.json
```

`Store.InspectCurrent` 校验当前完整 namespace/placement/authority 的水位和身份。`RestoreNamespace` 将当前库复制到全新目录，只替换选中 ID 的文件数据与历史，保留当前 catalog、其他空间及其 VolumeID；目标的备份保护根取当前与备份的并集，pin ID 相同但内容不同会拒绝。当前与选中备份的所有最终对象都经过完整读取验证后才发布。

恢复使用更高 epoch 和不同 incarnation（可显式传 `--new-epoch`、`--new-incarnation`），保留当前 WAL 前缀并追加目标空间替换记录，使全新 standby 仍可重建所有租户。整个恢复批次默认上限 64MiB，可用 `--max-mutation-bytes` 调整至最多 256MiB；单 namespace WAL payload 最多 4MiB，超限拒绝。镜像及记录复制有界，失败不修改来源、不发布半目录。

输出 authority 仍未激活。当前加权 Raft 部署先隔离原投票组，再用 `cpfs server raft-init --journal` 把完整恢复日志生成新组；空 native 副本从已提交日志重建，完成新 quorum 屏障和 Data 持久门禁 ACK 后才准入。独立 Auth 同样须对齐新 signing generation。命令顺序见[Meta恢复](../../../docs/weighted-meta-recovery.md)。CLI 不自动启动进程或隔离旧主。完整 `Store.Restore` 拒绝 v3，单空间恢复必须显式使用 `RestoreNamespace` 和当前完整状态。
