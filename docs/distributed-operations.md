# 分布式运行与维护

当前部署使用独立 Meta/Auth 加权 Raft 组、对等 Gateway 与 RF3 Data。拓扑、初始化和启动命令见[加权 Raft 部署](weighted-deployment.md)，配置层次与 Nginx 见[网关与认证](gateway-auth.md)，账号归属见[多用户命名空间](namespace-multiuser.md)。

Meta 的 namespace 与 placement 共用一条应用日志，Auth 的账号变更使用独立共识组。主故障由存活加权多数自动选举；网关成员数量不参与 quorum。维护、备份和新授权必须通过当前 leader 的门禁，少数派不能继续发布文件版本。

Meta `/healthz` 返回 200 的条件是该节点有活动文件服务、当前 Authority quorum 有效，并且 placement 的当前 Registry 快照仍有三个不同的健康、非 draining、容量足以容纳最大对象的 Data。Data 注册租约短暂过期时返回 503；恢复心跳且 readiness 重新成立后自动返回 200。该检查不代替写入时的 admission 或 Raft 提交，也不会重放失败请求；客户端应把 503 当作暂不可用，不应直接重试已经部分提交的写。`/replicaz` 是诊断快照，不是 readiness 判据。

## 显式回环 pprof 诊断

`server meta` 与 `server data` 默认不启动 Go pprof。只有显式传入 `--pprof-listen`，或在对应角色的 TOML 表中设置 `pprof_listen`，才打开独立诊断 HTTP listener；它不并入 `/healthz`、Gateway、Data 或 Meta 的业务端口。

```bash
cpfs server meta -c ~/.compactfs/config.toml \
  --cluster-config ./credentials/meta-a1.json \
  --listen 127.0.0.1:7410 --pprof-listen 127.0.0.1:0
cpfs server data -c ~/.compactfs/config.toml \
  --cluster-config ./credentials/data-1.json \
  --listen 127.0.0.1:7411 --directory /data1/cpfs/data-1 \
  --pprof-listen '[::1]:6061'
```

```toml
[meta]
pprof_listen = "127.0.0.1:6060"

[data]
pprof_listen = "127.0.0.1:6061"
```

地址必须是字面回环 IP：`127.0.0.0/8` 或 `::1`。`0.0.0.0`、`::`、主机名、IPv6 zone 和其他接口地址在打开 listener 前拒绝。端口 `0` 由内核分配，启动时 stderr 输出实际 `compactfs pprof role=... listen=...`。该 listener 随服务 context 取消，退出时先 `Shutdown`、等待在途请求后再返回；关闭错误与主服务终态合并报告。

只提供 `/debug/pprof/`、`cmdline`、`profile`、`symbol`、`trace`，以及 `heap`、`allocs`、`goroutine`、`block`、`mutex`、`threadcreate` 六个命名剖面；其他路径返回 404。例如：

```bash
go tool pprof 'http://127.0.0.1:6060/debug/pprof/profile?seconds=30'
curl 'http://127.0.0.1:6060/debug/pprof/heap?debug=1'
```

pprof 不提供认证，并可能暴露命令行、堆内容和运行栈。仅在受控本机维护窗口显式启用；不要通过反向代理、SSH 远程转发或容器端口发布到非回环接口。

## 资源与撤销

```bash
cpfs auth namespace create -gw http://gateway:7420 \
  --cluster-config ./cluster/admin.json --name team-a \
  --quota-bytes 107374182400 --workers 4 --max-inflight 16 --weight 2
cpfs auth key create -gw http://gateway:7420 \
  --cluster-config ./cluster/admin.json --namespace team-a --out ./team-a.json
cpfs mount --cluster-credentials ./team-a.json -gw http://gateway:7420 ./mnt
```

配额限制逻辑文件增长；缩容不会删除已有文件。Meta 的磁盘缓存、读缓存和后台 worker 是进程总预算。各空间显式预留后，剩余容量按权重分配，并发还受共享准入上限限制。raw 缩容保留脏数据及 pin，并对后续写入反压；启用缓存时每空间 raw 预算至少能容纳一个 chunk。

```bash
cpfs auth key rotate -gw http://gateway:7420 \
  --cluster-config ./cluster/admin.json --ak OLD_AK --out ./team-a-new.json --wait
cpfs auth namespace disable -gw http://gateway:7420 \
  --cluster-config ./cluster/admin.json --namespace team-a --wait
```

`--wait` 等待 Meta 已接收的旧请求退出，并将同一撤销前缀持久安装到全部配置 Data 和在线 Compute。某个需要确认的节点离线时，Auth 变更可能已经提交，命令仍会报告 ACK 未齐；不能把命令失败理解为撤销被回滚。已交付的数据无法收回。重新启用空间或换用新密钥需要重新认证，旧票据不会因此恢复有效。

## 修复与迁移

Meta 默认每十秒执行有界 repair/rebalance，`--maintenance-interval 0` 可关闭。Data 上报实际容量与可用空间；`--weight 0` 使用自动容量权重，显式正权重覆盖。Region 用于放置和读取优先级，不改变投票权或身份。以 `--draining` 重启目标 Data 后，旧有效副本仍可读取，新放置避开该节点；后台迁移验证目标持久回执后才更新位置索引。

```toml
[meta.maintenance]
interval = "10s"
gc = false

[data]
weight = 0
draining = false
request_timeout = "2m"
```

手动操作也受扫描、字节和时间预算限制：

```bash
cpfs server maintain -gw http://gateway:7420 --cluster-config ./cluster/admin.json \
  --operation repair --max-objects 128 --max-bytes 64MiB --timeout 30s
cpfs server maintain -gw http://gateway:7420 --cluster-config ./cluster/admin.json \
  --operation rebalance --max-objects 128 --max-bytes 64MiB
```

返回游标可继续下一页，出错时保留已确认进度。复制完成后以共识日志中的 CAS 发布新 RF3 位置；失败或取消不会删除旧实体。RF3 至少需要三个可写且身份不同的 Data；一个节点故障后，要恢复三个副本，需要健康备用节点承接。

## Writer Lease 管理

严格 Meta 的 durable writer lease 可通过 admin 身份诊断、精确撤销或条件换代。`-c` 指向应用 TOML，`--cluster-config` 必须指向 `role=admin` 的 JSON；端点默认取身份文件的 `meta_server`，也可用 `--server` 或全局 `-gw` 覆盖。

```bash
cpfs server writerlease list -c ~/.compactfs/config.toml \
  --cluster-config ./cluster/admin.json --writer-id writer-a --limit 64
cpfs server writerlease revoke -c ~/.compactfs/config.toml \
  --cluster-config ./cluster/admin.json --id LEASE_ID --epoch 8 --fence 1 \
  --reason "operator fenced delayed writer"
cpfs server writerlease revoke -c ~/.compactfs/config.toml \
  --cluster-config ./cluster/admin.json --namespace-id NS_ID --file-id 42 \
  --range-start 1048576 --range-end 2097152 --reason "stop writer range"
cpfs server writerlease fence -c ~/.compactfs/config.toml \
  --cluster-config ./cluster/admin.json --expected-fence 1 --reason "replace Meta generation"
```

exact revoke 必须原样携带 `list` 返回的非零 `{id, epoch, fence}`；CLI 不会自动补齐，也不会在超时后重试 mutation。selector revoke 的无匹配结果是成功且 `revoked=0`。`list` 的 `--limit` 是单页上限，当前没有 continuation cursor。默认空间的 namespace ID 是空字符串，因此 file/range selector 需要非空 namespace ID；默认空间应先 `list` 再按完整 token 精确撤销。

Revoke 与外部 Writer 的 metadata commit 在同一 Authority gate 线性化。撤销先提交时旧 token 后续 commit 返回 stale，但已经准入的 Data PUT 仍可能完成并留下不可变 orphan；在撤销前已经确认提交的映射按提交顺序保留。Fence 必须携带刚观察到的 generation，旧观察返回冲突。paired/eventual Meta 没有持久 lease manager 时明确返回 unavailable。

## 本机 Applied Snapshot 检查点

管理员可以让当前 Meta leader 在完整应用前沿捕获一个带校验的本机 Authority 检查点。命令先执行新的 quorum 读屏障，并要求全部已注册 domain 都有 capture/restore participant；不接受操作员指定路径、generation 或 payload。

```bash
cpfs server snapshot create -c ~/.compactfs/config.toml \
  --cluster-config ./cluster/admin.json
```

输出只描述已持久发布的检查点，不返回 payload：

```json
{"generation":1,"last_included_index":19,"last_included_term":3,"commit":21,"applied":19,"bytes":4096,"sha256":"..."}
```

`last_included_index` 是 Raft 应用前缀，不是业务 namespace 的文件数量；`bytes` 与 `sha256` 覆盖 opaque `CPFSAUS1` payload。成功结果只保证该 Meta 本机的检查点文件与 Raft anchor 已发布，不表示 follower 已安装、WAL 已裁剪或远端崩溃后可独立恢复。启动恢复现可从验证过的 durable pending cut 跨 NodeID 重建 Authority base，并按 placement source/local 双身份安装 native；运行中 InstallSnapshot 由受控 Meta 重开关闭并重跑完整启动门禁。创建检查点本身不会调用下述 WAL compaction。真实三 Meta 子进程已覆盖 follower 重启和测试自有 relay 隔离后的安装、旧 leader 整进程 `SIGSTOP`、replacement 提交及恢复后追赶；这些仍是同机 loopback 证据，物理掉电、torn write 和任意非 relay 网络分区未验收，详见[快照安装验证](raft-snapshot-validation.md)。不能把它当作在线恢复完成。

## 显式 Raft WAL 前缀回收

本操作默认关闭，只由 Admin 在明确维护窗口发起，不会由启动、恢复、snapshot 创建或后台维护自动调用。先在 Meta 启动参数启用：

```bash
cpfs server meta --allow-raft-wal-compaction ...
```

或在 TOML 中设置：

```toml
[meta.raft]
allow_wal_compaction = true
```

未启用时，服务端在授权和请求解析前返回 `not_found`：无论调用者角色或请求内容，控制方法都表现为不存在，不会打开 WAL 或调用底层回收。启用后仍必须使用 `role=admin` 的身份文件，并发送严格空对象：

```bash
cpfs server raft compact-wal -c ~/.compactfs/config.toml \
  --cluster-config ./cluster/admin.json
```

请求固定为空 `{}`，没有 index、generation、term、snapshot 路径或保留起点参数。唯一裁剪上界来自 Authority 当前 active、已应用且在本进程重新验证过的 snapshot；当前 Meta 还必须是 active leader，fresh `ReadBarrier`、全部注册 domain 的 native applied watermark、进程内 snapshot proof、文件/anchor/WAL 完整性以及保留 tail 检查都必须通过。任何条件不满足都会 fail closed。该操作不创建 snapshot，也不把创建 snapshot 当作验证 proof。

成功输出描述本次可证明的前缀回收：

```json
{"leader_term":7,"snapshot_generation":3,"compacted_through":19,"compacted_term":5,"durable_commit":23,"raft_applied":23,"raft_last":25,"retained_first":20}
```

重复执行是幂等的，不会越过同一 active snapshot 扩大边界。成功只说明已验证 snapshot 覆盖的 WAL 前缀不再被该 Meta 保留，不是新 term 的读证明，也不保证 bbolt 物理文件缩小或主机磁盘立即释放；被删除页只进入 freelist。真实 SIGKILL、掉电、torn write、目录 fsync 故障和跨物理机仍未验证。

## 备份保护与 GC 边界

当前 Raft 模式没有接入跨 leader 的物理删除 fencing，启动时拒绝 `--maintenance-gc`，手动 `--operation gc` 也保持禁用。不要在配置中开启 `gc = true`。自动 repair/rebalance 会改变位置记录，但不会主动删除迁移遗留的 Data 实体。

备份保护登记与对账可独立使用，为保留对象保存准确的 backend 身份、manifest key 与 digest：

```bash
cpfs server backup protect -gw http://gateway:7420 \
  --cluster-config ./cluster/admin.json --backend /backup/cpfs --key MANIFEST_KEY
cpfs server backup reconcile -gw http://gateway:7420 \
  --cluster-config ./cluster/admin.json --backend /backup/cpfs --limit 128
```

对账只释放已确认发布、现已确认不存在且没有活动上传的保护。发布结果不明或崩溃留下的未完成记录继续保留并报告 `ambiguous`；它不会猜测远端上传是否仍可能完成。备份 backend 必须使用原来的准确路径或 S3 位置。

恢复镜像可能包含捕获时尚未发布的自身保护记录。对可信且仍存在的 manifest 执行 `backup protect --key`，可补全原 pin 的位置绑定；没有 manifest 或无法证明发布结果的记录继续保留。这些保护操作不表示当前已经允许物理 GC。

## 备份与恢复

```bash
cpfs server backup create -gw http://gateway:7420 \
  --cluster-config ./cluster/admin.json --backend /backup/cpfs --retention 7
cpfs server backup list --backend /backup/cpfs
cpfs server namespace-backup create -gw http://gateway:7420 \
  --cluster-config ./cluster/admin.json --namespace team-a --backend /backup/cpfs
cpfs server namespace-backup list --namespace team-a --backend /backup/cpfs
```

完整备份排空所有空间的后台提交，在同一 authority barrier 捕获 namespace、placement、authority 三镜像；上传不占该屏障。manifest 保存当前与历史文件引用的对象根，不包含全部 Data 实体，也不包含独立 Auth DB。

单空间恢复以当前完整集群为基底，仅替换目标空间，保留其他用户的最新数据、当前备份保护与完整 WAL 历史。恢复输出到新目录，拒绝覆盖来源；全组灾备前必须停止并隔离旧组，避免旧服务继续使用原身份和票据代数。

恢复后的完整应用 journal 通过 `cpfs server raft-init --journal` 转换为新共识 generation 的 genesis，再从全空 native 状态重放，不能只改 GroupID 或把旧 DB 放到空 Raft 组旁边。完整备份及单空间恢复、三成员重建、恢复后写入和再次切主已通过真实 HTTP 的正常及 race 回归，步骤见[Meta Raft 灾备恢复](weighted-meta-recovery.md)。[跨机验证](weighted-crosshost-validation-20261109.md)是在 SIGKILL 一个 Data 后启动一个由运行器管理的备用 Data，并验证 RF3 后台修复和读回；它不是进程、成员或节点自动重建，也不代表在线成员变更。

Auth 身份库单独备份。严格恢复永久退休备份中的 client/reader AK、擦除所存 SK，保留账号和配额，再为用户发放全新 AK。新 Auth 组必须使用一致恢复 seed，旧进程和旧 WAL 不得重新加入；保留的管理与服务身份仍需按最新可信撤销记录核对。完整命令见[Auth Raft](weighted-auth.md)。

## 验证记录

当前默认 Raft 的自动换主、远程 Meta 空盘重建与 RF3 备用修复见[两物理机验证](weighted-crosshost-validation-20261109.md)。票权与少数派门禁测试范围见[协议说明](weighted-raft.md)。

2026-11-09 早期的[账号回归](distributed-accounts-validation-20261109.md)、[维护回归](cluster-maintenance-validation-20261109.md)、[批量签票对照](read-grants-validation-20261109.md)保留各自版本和测试边界；其中旧主备或 GC 操作结果不代表当前 Raft 模式已经开放相同操作。历史计时也不替代当前多数派确认路径的吞吐测试。
