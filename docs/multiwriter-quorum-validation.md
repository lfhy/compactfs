# 三个真实 Meta 进程的网络分区和恢复

此前[单 Meta 强杀](multiwriter-fuse-append-validation.md)证明了同卷重开。本测试使用固定三 voter，每个票权 1，优先级 120/100/80；各有单独的 native 元数据库、placement DB 和共识 WAL。两个 Gateway、独立 Auth、三个 RF3 Data 和可替补 Data 也都是实际产品进程。所有放在同一 XFS 主机的隔离目录，使用 loopback；没有伪造服务端 RPC、使用模拟共识或改宿主网络。

```sh
WORK=$(mktemp -d /data1/cpfs-multiwriter-XXXXXX)
CGO_ENABLED=0 GOWORK=off go build -trimpath -o "$WORK/compactfs-quorum" .
python3 -B scripts/verify-weighted-cluster.py --local-only \
  --binary "$WORK/compactfs-quorum" --work-root "$WORK" --mib 1 \
  --report "$WORK/quorum-verified.json"
```

对每个方向的 Raft 连接单独部署一个 TCP 转发入口，对等 RPC 仍穿过实际 Gateway，客户端走独立真实入口。阻断时 shutdown 活跃 socket 并拒绝重连；完全不更改 PID 或存储。SDK probe 带明确请求超时，已被拒绝和未确认的写均从多数派读取并检查路径不存在。

| 故障 | 可验证结果 |
| --- | --- |
| 旧 leader 双向隔离 | 旧进程仍活，指定旧 leader 路由无法确认强读或新写；另外两个 Meta 产生新 leader 并读写 RF3。 |
| 再切断其余两条对等链路 | 所有 Meta 仍活但没有连通多数，另一原 leader 同样不能确认读写。 |
| 恢复全部连接 | 三节点 term 重新一致、客户端重复校验完整持久文件，两次未确认写入的目标均不存在。 |
| SIGKILL 当前 leader 与旧进程重回 | 其余多数自动选主；已确认文件完整可读，新 leader 提交新数据，旧进程追上。 |
| Meta 完整盘丢失与仅 authority 丢失 | 仅移动测试自产目录；保留数据作证。空盘由存活多数重放；仅 authority 丢失时两 native 文件原哈希未变，随后均重开确认数据。 |
| SIGKILL Data 并加入替补 | 已知数据继续可读；停止已追平的 Meta 副本，按真实 placement DB 核对所有记录均有三份不同 Data、副本已换到替补。 |

失败也保留：`quorum-first.json` 的 no-quorum Go probe 使用通用 90 秒 timeout，外部进程等待过早结束；调整为专用 4 秒 context。`quorum-second.json` 复联瞬间采到不同 term 的两个本地 leader/active 报告，旧进程已在独立路由探针中被 quorum 屏障挡住。修正 runner 复联等待三节点 term 跟进；同 term 的重复 active 仍判失败。服务本身仍应用每次强读/提交的多数派门禁，不能把本地状态字段当作可写结论。

该回归目前还在同一流程内暂停独立 writer：先以 admin 精确撤销验证迟到 commit 返回 stale，再跨真实多数分区和 `FenceAll` 验证旧 writer 不能发布、新 writer 窗口保持，见[暂停 writer 与 Fence 验证](multiwriter-delayed-writer-validation.md)。暂停发生在首个 Data PUT 前，不是已发送 commit frame 的网络延迟；也不覆盖 Data 写票撤销、物理链路、Raft 快照压缩或成员变更。`--local-only` 未运行任何 SSH 操作。

集中重启时 Meta 就绪可能先于 Data lease 续期，曾得到可重试的 `required replicas unavailable`；另一次初步尝试的 registry 查询未在严格服务上提供。最终 runner 等旧 Data 租约窗口经过后，要求当选 Meta 和三个 Data 的实际 `/healthz` 全部就绪，之后才执行完整校验；文件 mutation 不重试。最终报告 `/data1/cpfs-multiwriter-Racp62/quorum-health.json` 成功，共 7 项检查及 23 个 SDK 操作，产品 SHA256 `7f64e49025a2b85b79b84611b798e5348797f13a0f85a17698de9e1250b06bdf`，仅 runner 与构建基线 `f6c0f23` 存在未提交差异。
