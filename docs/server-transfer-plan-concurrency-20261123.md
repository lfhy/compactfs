# 兼容 HTTP 传输计划的并发边界（2026-11-23）

`read.plan`/`write.plan` 属于远端 core.Access 的兼容 HTTP 数据路径，不是 direct Data/RF3 路径。本步将其 core 读取和 Auth 签票移出 `files.Server.mu` 的长时间覆盖，并保留发布前复核。

## 生命周期与容量

1. `s.mu` 下校验 closed、session/principal、句柄、范围、最大 I/O 和 `write.plan` 的活动 direct lease。
2. `read.plan` 在 `s.mu -> f.mu` 锁序下固定 DataFile，释放 `s.mu` 后在 `f.mu` 内复制有界快照；争用文件锁时释放状态锁并按 context 重试。`write.plan` 不访问正文。
3. 计划在离开状态锁前保留一个 pending slot；`len(plans)+pendingPlans <= MaxPlans`。待签 read 的 `MaxIO` 缓冲也受该上限约束。
4. `f.mu` 释放后签发精确 STS。任何失败、取消或 panic 都归还 pending slot；`ReadAt` panic 时也释放文件锁。
5. 每次会话关闭尝试都会更换仅驻留进程内的 session 身份，即使 `CloseLocal` 失败、句柄留待重试也是如此。等待文件锁和签票的操作必须仍属于第一次准入时的同一身份；它不能在成功关闭后重建会话，也不能在关闭失败后复活旧计划。
6. 发布前重新取得 `s.mu`，检查 context、closed、session/principal/handle/file、ID/容量及 write 的活动 direct lease；在可能耗时的 lease 清理之后再次检查 context 和期限。计划期限不得超过返回的 credential 期限，过期或超过请求期限的 credential 被拒绝。会话关闭、lease 仍活动或同进程 direct lease 代次更替后，迟到签票不会发布旧计划。
7. HTTP body 仍在 transfer 入口校验 STS、长度、hash、计划和会话，写入仍受文件锁与后续门禁约束；请求失败不能解释为已提交或自动重放。

`file.close*`、session close/Quiesce、全局 sync、direct lease/Store/Raft 路径仍保留原状态锁和权威边界。read 计划的数据是持 `f.mu` 时复制的快照；签票期间其他合法操作可以推进，不能把后续签发时间解释为新鲜读取时间。HTTP GET 一旦已经取得计划引用，后续 session close 不保证撤回已经准入的快照传输。签票回调如果不响应取消，可持续持有一个有界 pending slot 和 read 快照直至返回；回调必须允许并发、响应 context 且不得 panic。

本页对应的早期版本只检查活动 lease，direct lease 获取后又释放的旧计划仍可能提交。后续已补充同一服务进程内的代次拒绝和独立 writer 子进程回归；该代次并不持久，也不覆盖兼容 HTTP 写回的后台元数据提交。完整条件与限制见[HTTP 写代次](server-http-write-epoch-20261123.md)，不能将其表述成跨 leader 的 durable fencing。

## 测试与限制

新增 `fs/cluster/files/plan_operation_test.go` 和 `plan_epoch_test.go`：真实 HTTP/WebSocket + core Local backend 覆盖阻塞读取时无关文件进展、同文件等待取消、成功/失败关闭期间的等待与签票、pending slot 容量、签票失败/取消及有效期限；独立 direct fixture 覆盖签票期间取得 direct lease 后旧 write 计划拒绝发布。`transfer_fence_order_test.go` 覆盖 HTTP body 中途获取并维持或释放 direct lease，以及 HTTP 写先持文件锁的相反顺序。后两项 fixture 的 Data backend 是进程内 Memory，只验证控制协议负控，不替代真实多进程故障测试。

2026-11-23 在低优先级、`GOWORK=off` 下执行：本步新增测试按组重复 3 次 PASS；`CGO_ENABLED=0 go test -p=1 ./fs/cluster/files -count=1` PASS（5.842s）；加入诊断对照测试后 `CGO_ENABLED=1 go test -p=1 -race ./fs/cluster/files -count=1` PASS（19.848s）。整仓 `go test -p=2 ./...`、`go vet -p=1 ./...` 和纯 Go build 均 PASS；整仓测试通过前的两种临时目录失败及私有 bind 重跑见交接记录。

## 受控阻塞的前后对照

另在旧 `5098761` evidence 已中止并退出后，使用同一个 `TestPlanIsolationDelayMeasurement`（SHA-256 `fa1a446e3292211b7ad9a9cb98947288f7dcdaa034faa7cf587ea175903e99fb`）对 baseline `1b19c01` 与本步候选交错运行两轮。两边都是同机 HTTP/WebSocket、core Local backend、64 KiB raw chunk；一个空文件的 1 字节读取由测试包装器固定阻塞 150 ms，计时另一个文件的 `Truncate(1)` RPC，计时区间不含 fixture 创建或该读取释放。每轮 5 个样本，单位微秒：

| 版本 | 第 1 轮 | 第 2 轮 | 10 个样本中位数 |
|---|---|---|---:|
| baseline `1b19c01` | 150371, 150546, 150338, 151477, 150260 | 150318, 150616, 150349, 150806, 150316 | 150360 |
| 本步候选 | 267, 732, 215, 549, 297 | 276, 771, 224, 525, 271 | 286.5 |

每轮均执行 `CGO_ENABLED=0 GOWORK=off GOMAXPROCS=1 go test -p=1 ./fs/cluster/files -run '^TestPlanIsolationDelayMeasurement$' -v -count=1`，绑定 CPU95、`nice -n 19`、idle I/O；baseline 使用 `/srv/compactfs-xfs/disk4/cpfs-plan-ab-OhLSxm/baseline` 的独立 `1b19c01` clone 并添加同一测试文件，候选使用当前工作区代码。环境为 Linux 6.12 x86-64、Go 1.26.0、96 逻辑 CPU 的 Xeon Gold 6336Y；临时文件在 `/tmp` 的 XFS。四轮测试均 PASS。

这是刻意注入延迟下的锁隔离诊断：旧版另一个 inode 等待读取释放，候选可以提前完成。它不是稳定态吞吐、百万文件、跨进程、多节点、持久化或生产延迟的证据，也没有测量 `Sync(true)`；共享主机仍有其他负载。定向回归中一部分与 disk4 旧 evidence 有时间重叠，不能用于性能资格。本步没有改变卷格式、RF3、writer fencing 或持久化等级；正式性能 A/B 仍需干净提交、同数据集和同拓扑。
