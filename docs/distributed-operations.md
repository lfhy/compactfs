# 分布式运行与维护

部署命令、分层配置和 Nginx 示例见[网关与认证](gateway-auth.md)，账户操作见[多用户命名空间](namespace-multiuser.md)，主备切换见[Auth HA 与 Meta 监督器](auth-ha.md)。本页整理运行中的维护顺序。

```mermaid
flowchart LR
  C[客户端 FUSE / NBD / Afero] --> G[Gateway 对等集群]
  G --> A[Auth 主备：账户与 STS]
  G --> M[Meta 主备：命名空间与 placement]
  M <-->|统一同步 WAL| S[Meta standby]
  M --> A
  M --> D[Data 节点池：RF3]
  C -->|direct HTTP| D
  G -->|proxy HTTP| D
  M --> X[Compute：CPU / 加速卡]
  M --> B[独立备份 backend]
```

Gateway 保存 peers 和服务租约；它负责发现与转发。Auth 保存账户、稳定 NamespaceID、多组 AK/SK、资源策略和撤销记录；事务提交后发布内存快照。Meta 保存文件引用及副本位置，数据量由 Data 节点池分担。主备一致性由同步 WAL 和 fencing 保证，Gateway 成员数量不参与决定元数据提交。

进程内默认明文 HTTP，同端口 WebSocket 控制、流式数据和 HMAC 身份验证；内容完整性使用 XXH3-128。公网入口可由 Nginx 终止 TLS。直连和代理保留相同校验与提交边界。

## 资源与撤销

```bash
cpfs auth namespace create -gw http://gateway:7420 \
  --cluster-config ./cluster/admin.json --name team-a \
  --quota-bytes 107374182400 --workers 4 --max-inflight 16 --weight 2
cpfs auth key create -gw http://gateway:7420 \
  --cluster-config ./cluster/admin.json --namespace team-a --out ./team-a.json
cpfs mount --cluster-credentials ./team-a.json -gw http://gateway:7420 ./mnt
```

配额限制逻辑文件增长；已有文件不会因缩容被删除。Meta 的磁盘缓存、读缓存和后台 worker 是进程总预算。每空间可显式预留缓存，剩余容量按权重分配；并发上限还受共享调度器限制。raw 缩容保留脏数据及 pin，并对后续写入反压；新空间的 raw 预算必须至少容纳一个 chunk。

```bash
cpfs auth key rotate -gw http://gateway:7420 \
  --cluster-config ./cluster/admin.json --ak OLD_AK --out ./team-a-new.json --wait
cpfs auth namespace disable -gw http://gateway:7420 \
  --cluster-config ./cluster/admin.json --namespace team-a --wait
```

`--wait` 等待 Meta 已接收的旧请求退出，并将 AK revision 撤销门禁持久安装到全部配置 Data 和在线 Compute。失败时 Auth 变更可能已经提交，命令不会宣称全节点撤销已完成。已交付到客户端的数据无法收回。重新启用空间或更换密钥后需要重新认证；旧票据不会因重新启用而恢复有效。

## 修复、迁移和 GC

Meta 默认每 10 秒执行有界 repair/rebalance，可用 `--maintenance-interval 0` 关闭。Data 上报实际磁盘容量与可用空间；`--weight 0` 使用自动容量权重，显式正权重覆盖。以 `--draining` 重启目标 Data 后仍可读取旧副本，新的放置会避开它，后台迁移等待新副本持久确认后更新位置索引。

```toml
[meta.maintenance]
interval = "10s"
gc = false

[data]
weight = 0
draining = false
request_timeout = "2m"
```

维护也可以按扫描、字节和时间预算手动执行：

```bash
cpfs server maintain -gw http://gateway:7420 --cluster-config ./cluster/admin.json \
  --operation repair --max-objects 128 --max-bytes 64MiB --timeout 30s
cpfs server maintain -gw http://gateway:7420 --cluster-config ./cluster/admin.json \
  --operation rebalance --max-objects 128 --max-bytes 64MiB
```

返回的游标用于继续下一页，操作出错时保留已确认的进度。RF3 池至少需要三个可写且身份不同的 Data；停止一个节点后要恢复 RF3，需要第四个可用节点承接。

GC 默认关闭。升级前已经存在的备份先逐个登记保护，确认后以 `--maintenance-gc` 启用；新运行时创建的备份自动登记。GC 同时保护当前文件、历史版本、保留备份和未完成上传租约，并在文件发布冻结期间确认完整根集合。

```bash
cpfs server backup protect -gw http://gateway:7420 \
  --cluster-config ./cluster/admin.json --backend /backup/cpfs --key MANIFEST_KEY
cpfs server maintain -gw http://gateway:7420 --cluster-config ./cluster/admin.json \
  --operation gc --max-objects 128 --max-bytes 64MiB --grace 24h
cpfs server backup reconcile -gw http://gateway:7420 \
  --cluster-config ./cluster/admin.json --backend /backup/cpfs --limit 128
```

备份删除后的 reconcile 只释放已确认发布、现已确认不存在且没有活动上传的保护。发布结果不明或旧进程崩溃留下的未完成记录会保留并报告 `ambiguous`；它不会猜测远端上传是否还会完成。备份后端必须使用原来的准确路径或 S3 位置。

恢复镜像可能含有捕获时尚未发布的自身保护记录。对仍存在且可信的 manifest 再执行一次 `backup protect --key`，可验证并补全原 pin 的位置绑定；后续删除与 reconcile 即可正常释放。没有 manifest 或无法证明发布结果的记录继续保留。

## 备份与恢复

```bash
cpfs server backup create -gw http://gateway:7420 \
  --cluster-config ./cluster/admin.json --backend /backup/cpfs --retention 7
cpfs server namespace-backup create -gw http://gateway:7420 \
  --cluster-config ./cluster/admin.json --namespace team-a --backend /backup/cpfs
cpfs server namespace-backup list --namespace team-a --backend /backup/cpfs
```

完整备份先排空所有空间的后台提交，再在同一 authority barrier 捕获三个协调镜像；上传不占该屏障。单空间备份只发布所选空间的逻辑镜像与 placement，不带会回退其他用户的旧全局 WAL。manifest 依赖当前与历史文件实际引用的对象；未引用的 placement 行不阻止后续 GC。

单空间恢复以**当前完整集群状态**为基底，只替换目标空间，保留其他用户的最新数据和当前备份保护。必须先停止旧 Meta 及导出并执行真实 fencing，恢复输出到新目录，不覆盖来源：

```bash
cpfs server namespace-backup restore \
  --cluster-config ./cluster/meta-b.json --backend /backup/cpfs --key MANIFEST_KEY \
  --current-directory ./stopped-meta-state --directory ./recovered-meta-state \
  --members ./data-members.json --node-id meta-b --peer-node-id meta-a \
  --output-config ./recovered-meta-b.json
```

`--current-directory` 默认包含 `namespace.db`、`placement.db`、`authority/authority.db`，其他布局用 `--current-namespace`、`--current-placement`、`--current-authority` 显式指定。新 epoch/incarnation、完整 WAL 回放、新同步备用和全部 Data 门禁 ACK 完成后才能开放读写。

Auth 身份库单独备份。灾备恢复永久退休备份中的全部用户 AK；保留账户和配额，重新发放用户密钥。两个 Auth 必须从同一恢复基线建立新复制状态，旧进程和旧 WAL 不得重新加入。保留的管理与服务身份还需按可信撤销记录对账；具体步骤见[Auth 主备](auth-ha.md)。

## 验证记录

本轮全量测试、真实子进程、race 和跨机复验见[收尾验证](distributed-release-validation-20261109.md)。

[跨机账号与重启回归](distributed-accounts-validation-20261109.md)覆盖真实多用户管理、撤销和持久状态；[两物理机维护回归](cluster-maintenance-validation-20261109.md)覆盖 RF3 修复、加权迁移、draining 和重挂校验；[批量签票对照](read-grants-validation-20261109.md)记录读计划的控制路径优化及测量边界。
