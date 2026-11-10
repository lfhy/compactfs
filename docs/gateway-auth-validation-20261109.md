# 独立 Auth / 对等网关回归

本页保留当时源码快照的包名、版本和测量记录；下方当前复现命令与源码导航已按现有目录调整。

本轮验证 `cpfs auth`、`cpfs gw`、全局 `-gw`、服务公共/端口实例配置和持久 peers。[部署说明](gateway-auth.md)记录配置优先级、确认边界和 Auth 代数更新步骤，[原始报告](gateway-auth-validation-20261109.json)保存两轮进程、参数、目录和二进制摘要。这里没有跨机吞吐对比。

## 真实进程与 FUSE

两个独立 `/data1` 目录、隔离 HOME，均通过：

- 三个网关先 A↔B、再 C↔B，最终每个节点都发现另两个；每个 `gateway-PORT.toml` 保存两条 peers。
- Auth 注册到 B，Meta 注册到 A，三个 Data 注册到 C；任一网关都发现全套服务，Data 经 C 连接 A 的 Meta。
- 一个真实 FUSE 客户端通过 C/direct 写入，另一个通过 B/proxy 完整读回；两者只用 `-gw`，不指定 `--server`。固定种子不可压缩 4 MiB、raw、1 MiB 窗口，backend fsync 后 RF3 每个 Data 都有对应实体。
- SIGKILL Auth 后，新的 mount 身份查询失败，已有认证会话的新 STS 也失败；Meta 未绕过远程 Auth。本次已确认数据不被替换。
- Auth 使用原状态库重启后再次写入、同步和读回成功。
- SIGKILL 网关 C，不再执行 join、也不传 peers 重新启动；从端口实例文件恢复成员，服务续租后新客户端完整读回。

拓扑为同一物理主机、回环 TCP、单 Meta 与 RF3；该进程回归不测双 Meta 提升，也不证明物理主机隔离或公网安全。Auth 代数推进、旧配置回退拒绝、客户端禁止自行签票、取消和关闭另由真实 HTTP/RPC 包级回归覆盖。

另有 `TestPairedMetaExternalAuthFailureAndRecovery` 使用双 Meta、三个 Data 的生产 runtime 与独立 Auth 在一个测试进程内进行真实 TCP 回归：停 Auth 后新客户端和 Data 不能认证，旧句柄新写失败且原数据保留，物理 Meta 复制身份仍能完成认证；使用原认证状态重启后，旧内容和新写均完整读回。该测试的正常和 race 均通过，不称作独立 OS 进程压测。

## 配置与依赖

`../flag` 本地提交 `425b66b` 增加 `ConfigFiles(...)`，`25b7dd0` 修正跨类型覆盖。其完整 test/vet/race 和中英文示例实际运行通过；未 push 或创建发布 tag。

compactfs 正式依赖仍是 `flag v1.1.2`，保留集中兼容解析；通过临时 modfile 替换本地新版后，原生 `ConfigFiles` 路径也运行同一组 cmd 测试。两种路径均验证全局→公共→实例→显式 `-c`→CLI 优先级、数组整体替换、父表被标量替换、端口选择和拒绝实例端口漂移。不会提交本地 replace 或修改全局 Go 配置。

全局 `-gw` 回归覆盖命令前后、join 目标之后、`--` 字面参数、其他参数值恰为 `-gw`、mount/blk 的 `--server` 优先级、默认凭据和 daemon 参数重放。peers 保存验证保留其他设置、0600、原子替换、配置/锁 symlink 拒绝和四个实际子进程并发写。

## 复现

```bash
CGO_ENABLED=0 GOWORK=off go test ./... -count=1 -timeout=180s
CGO_ENABLED=0 GOWORK=off go vet ./...
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
CGO_ENABLED=1 GOWORK=off go test -race ./cmd/... ./fs/cluster \
  ./fs/cluster/files ./fs/cluster/auth ./fs/cluster/gateway -count=1
python3 scripts/verify-gateway-cluster.py --binary bin/compactfs --mib 4
```

网关发现不代替 namespace/placement 的统一 WAL、fencing 或 Data 门禁；Auth 当前代数必须显式跟随 Meta 提升/恢复配置，并保留同一持久状态库。原有[主备与备份回归](distributed-v1-validation-20261109.md)保留历史范围，不能把它与本轮单 Meta 进程结果混成一次全拓扑压测。
