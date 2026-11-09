# Auth 主备与 Meta 自动切换

Auth 使用独立 bbolt 身份库和内存快照；主备以统一 WAL 同步管理变更。
备用不可查询身份、签票或接受账户修改；启动同时核对 WAL 水位与完整身份状态摘要，不能将不同 bootstrap 的两个空日志库误认为一致。

```bash
cpfs server init --directory ./cluster --auth-server http://auth-a:7430 --auth-standby-server http://auth-b:7430
cpfs auth --cluster-config ./cluster/auth.json --ha-config ./cluster/auth-a-ha.json --state ./auth-a.db --host 0.0.0.0 --port 7430 --advertise http://auth-a:7430 -gw http://gateway:7420
cpfs auth --cluster-config ./cluster/auth.json --ha-config ./cluster/auth-b-ha.json --state ./auth-b.db --host 0.0.0.0 --port 7430 --advertise http://auth-b:7430 -gw http://gateway:7420
```

两台 Auth 使用相同 bootstrap，独占各自数据库及复制 WAL。Auth 独立领导 epoch/incarnation 用于复制、fencing 和网关择主；Meta/Data 校验 STS 使用另一套签票 AuthEpoch/incarnation。Auth 切换只推进领导代数，已签且未撤销票据沿用 TTL；即时撤销通过 OriginAK/revision 门禁完成。统一废弃所有旧票必须协调推进 Meta/Data 的签票代数并获得全部持久门禁 ACK。

`cpfs auth promote` 必须在本机备用停止后使用真实外部 fencing 命令，发布全新同步备用配置。备用不可用时管理写入不确认；恢复必须重新核对前缀与状态摘要。网关依据 Auth 的物理 replica ID 与领导 epoch 选择主服务，RPC 仍认证逻辑节点 `auth`。

提升时的 replacement 目录是一个完整检查点：`auth.json`、`ha.json`、`state.db`、`state.db.authority/` 和 `promotion.json` 一起原子发布。将整个目录分发到新备用，并使用其中的 DB 和 WAL 启动：

```bash
cpfs auth --cluster-config ./replacement/auth.json --ha-config ./replacement/ha.json \
  --state ./replacement/state.db --host 0.0.0.0 --port 7430 \
  --advertise http://new-auth-standby:7430 -gw http://gateway:7420
```

不能只分发两个 JSON 后从空 DB 重建。尤其灾备恢复后的复制基线包含已退休用户 AK 和撤销前缀，原初始化 JSON 不包含这些状态。新主在备用的完整前缀和身份摘要确认前保持 inactive；发布失败可用同一个 FenceID 续作。

Meta 可使用 `cpfs server supervise` 管理自己创建的子进程。它检测持续不可达，执行真实 fencing，再调用幂等 provisioning 命令创建全新备用；追平 WAL、恢复状态并获得全部 Data 门禁确认后才开放新主。两个 Meta 不自行构成多数派，网关发现也不提供仲裁。

监督器参数与 Meta 参数用 `--` 分开，外部命令均为 JSON 参数数组，不交给 shell：

```bash
cpfs server supervise \
  --fence-command '["/opt/cpfs/fence", "meta-a"]' \
  --provision-command '["/opt/cpfs/provision-standby"]' \
  --replacement-config ./meta-a.json --replacement-directory ./fresh-standby \
  --peer http://new-standby:7410 --promoted-server http://meta-b:7412 \
  -- --cluster-config ./meta-b.json --metadata ./meta-b.db --listen 0.0.0.0:7412 --advertise http://meta-b:7412
```

fencer/provisioner 收到持久 `CPFS_FAILOVER_ID`、epoch、incarnation 等环境信息，必须按同一 ID 幂等处理。Linux 监督器崩溃会结束其自身子进程，随后可从持久阶段续作；其他平台拒绝自动监督。仅靠网络超时不能证明旧主停止，无法完成真实 fencing 时继续拒绝服务。

客户端只自动重试可安全重放的查询，重认证并核对卷和命名空间。未知结果的修改不会重放；旧句柄返回 ESTALE，应用需要重新打开。
