# direct/session 剩余门禁复验：真实 supervisor 换主与客户端重连（2026-12-10）

## 结论与范围

在 clean `4ebfedb4` 上复跑 direct/session 的两条真实进程门禁：

- `cmd/server` 的 `TestMetaSupervisorRealFenceReplacementAndClientReconnect`：
  真实产品 supervisor、fence/provision 脚本、产品 Meta 与三 Data 子进程；
  `-count=1` PASS 2.51s，`-count=3` PASS 2.51/2.50/2.66s（7.680s）。
- `fs/cluster/files` 的 `TestDirectReconnectRejectsStaleHandleAndOrphanPublish`：
  真实 Files/RF3 fixture；`-count=3` PASS 0.088s，focused race PASS 1.148s。

两者都是同宿主 loopback/进程故障测试，**不是**跨物理机、物理掉电、24h 保留或
正式性能资格。

## 环境与证据

- 源码 HEAD：`4ebfedb4deeb4e442429d69baa268ec5a1c41e29`，工作树干净。
- 产品 ELF：`/root/compactfs/bin/compactfs`，SHA-256
  `614395c38d266407f9e5fa6be8796c832590f8df9aec45675b33430c9b5f30bf`。
- 所有测试临时根显式放在 disk4，避免落 `/tmp`：
  - `/srv/compactfs-xfs/disk4/direct-failover-4ebfedb4/`
  - 日志：`supervisor.log`、`supervisor-count3.log`、`reconnect-count3.log`、
    `reconnect-race.log`

## 真实 supervisor 换主与客户端重连

```bash
mkdir -p /srv/compactfs-xfs/disk4/direct-failover-4ebfedb4
TMPDIR=/srv/compactfs-xfs/disk4/direct-failover-4ebfedb4 \
CPFS_SUPERVISOR_BINARY=/root/compactfs/bin/compactfs \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestMetaSupervisorRealFenceReplacementAndClientReconnect$' \
  -count=3 -v -timeout 20m
```

覆盖：

- supervisor 拥有并管理真实 Meta 子进程；同一 supervisor 崩溃被杀后，
  其 follower 子进程随之退出，不允许孤儿 Meta 继续持有 DB。
- 同一投递代理下已有客户端在换主后重新认证并 `Lookup` 成功。
- fence 脚本只允许杀匹配的主进程，写入 fence token/marker；provision 脚本
  启动 replacement 并等到 release 文件才允许 serving。
- replacement 在 fence/provision 完成前 `/healthz` 不返回 200。
- 客户端在代理主路径断开后经 supervisor 冗故障切换，先前确认的字节逐字节
  读回；随后新写由新 authority 接受并持久化。
- 持久 promotion 存在：replacement 配置 `AuthEpoch=2`、`AuthorityRole=leader`，
  且 `promotion.json` 文件存在。

该测试证明 supervisor 编排、fence/provision 顺序、客户端重连、确认数据读回和
durable promotion；它不覆盖跨机网络分区、物理掉电或 K8s/operator。

## 客户端重连 ESTALE 与孤儿不复活

```bash
mkdir -p /srv/compactfs-xfs/disk4/direct-failover-4ebfedb4/files
TMPDIR=/srv/compactfs-xfs/disk4/direct-failover-4ebfedb4/files \
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files \
  -run '^TestDirectReconnectRejectsStaleHandleAndOrphanPublish$' \
  -count=3 -v -timeout 10m

mkdir -p /srv/compactfs-xfs/disk4/direct-failover-4ebfedb4/files-race
TMPDIR=/srv/compactfs-xfs/disk4/direct-failover-4ebfedb4/files-race \
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/files \
  -run '^TestDirectReconnectRejectsStaleHandleAndOrphanPublish$' \
  -count=1 -v -timeout 10m
```

测试链断言：

1. generation 1 handle 先提交 64 KiB baseline。
2. 同一 handle 为同文件 `direct.begin` 并上传 64 KiB orphan，但不 publish。
3. 只断开 authenticated control 连接（server/catalog/Data 仍活），
   `Client.reconnect` 通过重新认证的连接关闭被 fence 的旧 session，
   再发布 generation 2。
4. 旧 handle 的 write/publish 均返回 `ESTALE`；旧 session 与未发布 plan
   立即清空，不再等 2 分钟 SessionTTL。
5. 已提交 baseline 逐字节不变；orphan 不在 placement 中，不覆盖已提交映射。
6. fresh handle 提交并读回新字节；旧 publish 仍 `ESTALE`。

focused race 无数据竞争报告。该测试不覆盖跨机重连延迟分布、24h 保留或
真实网络闪断。

## 仍然 OPEN

- 跨物理机、物理掉电、24h 保留、正式性能。
- 生产 K8s/operator 的 supervisor 替换与 drain 编排。
- 网络分区下的 supervisor 外部队列与双主拒绝（已有同宿主 netns/iptables
  scoped 证据，但不等于跨机资格）。
