# Scalar create panic cleanup 所有权修复（2026-12-03）

`create_data_with_lease` 在预约 cleanup permit 后调用可插入的 ordered committer。旧代码只在普通返回分支和较晚的 handle-install defer 中归还该 permit/转移 planned token；committer 在两者之间 panic 时，顶层 recover 会安装 namespace/service fail-stop，却遗留 permit 和可能已经提交的 lease。

新回归在旧 `31b33613` 上实际3/3失败：before-callback 保留1 permit；after-prepare 丢失 exact-token cleanup 且保留1 permit；after-committed-range 先经真实 weighted range6..7 提交并用 Validate 确认 token 仍存活，再观测相同遗漏。原 pendingHandles/mutation pin 归零、namespace/service poison、无普通 create 重放断言均保留。旧 FAIL 日志和旧 handler 原件留在 disk2 隔离证据根。

[scalar handler](../fs/cluster/files/create_with_lease_operation.go) 现在在预约 permit 前注册统一 cleanup defer。`leaseCleanupOwned` 只在成功安装 `f.createLease` 后转移一次；其余出口保持原结果分类：

| 出口 | 所有权处理 |
|---|---|
| 未产生 planned token，或确定无 proposal 的错误 | 只归还未使用 permit，不提交清理 |
| unknown、任何结果前缀、panic、Publish/handle-install 失败 | 将 exact planned token 与 permit 交现有异步 best-effort cleanup；不能从持有 namespace reservation 的 defer 同步等待 Authority |
| 成功返回 handle | token/permit 由 `f.createLease` 持有，沿原 begin/close/session 生命周期转移 |
| 无 batch cleanup queue 的自组装适配器 | 沿既有异步 `Release(ID, Epoch)` 路径，无新队列或 worker |

该 defer 合并原错误分支和较晚的 lease-owned defer，避免重复 enqueue/重复归还。所有 cleanup 仍由原 Authority、exact-token ReleaseBatch（或原非批量适配器）裁决。namespace fail-stop、未知结果不重放、原 cutoff/deadline/Sync/quorum/ACK 均保留。无新分布式接口、CLI/TOML、RPC、事件、snapshot 或卷格式；batch K8 路径没有改动。

[新增回归](../fs/cluster/files/create_with_lease_panic_cleanup_test.go) 还覆盖真实提交后的非批量适配器，以及 callback prepare 后确定无 proposal 的普通错误：后者只归还 permit，不调用 cleanup 或 poison。原 panic-after-prepare、late Apply、pre-admitted create 与 batch ownership 回归保留原断言。

本步为本机真实三 network-voter fixture 中的 lifecycle 修复；没有性能基准、跨机、三产品进程故障切换或物理掉电结论。此前 [native/WAL suffix +5.69% screen](authority-native-wal-suffix-screen-20261203.md) 绑定其原 archive/ELF，不能因这次 panic 修复而换成新 HEAD 的实跑。


## 验证与证据

最终两份 Go 文件、1580份 Go/module 输入与隔离 tested source 逐字节一致，旧测试未改。初始主树清单含1578份 Go/root module 输入；其余两份未变的 nested go-fuse module 文件沿用前步冻结原件并在提交前补全复核，初始清单原样保留。补丁 SHA `49beb02aefd5b9c880c3589e03b684fb6a3ae1859ee5edc9d90534f2c6e401d4`，隔离最终输入清单 SHA `f4e18b0e87a47b6bebca8c5947d46910438380ce682bf93a9a7699d3b559af27`。

| 主树命令 | CGO_ENABLED | GOWORK | 墙钟秒 | 退出码 |
|---|---:|---|---:|---:|
| `go test ./fs/cluster/files` | 0 | off | 112.565 | 0 |
| `go test -race ./fs/cluster/files` | 1 | off | 160.728 | 0 |
| `go test ./...` | 0 | off | 84.565 | 0 |
| `go vet ./...` | 0 | off | 1.307 | 0 |
| `go build -trimpath -o bin/compactfs .` | 0 | off | 3.028 | 0 |

全部运行数据与 TMPDIR 在 disk2 隔离目录。构建/依赖缓存使用各次实际环境，未修改全局 Go 配置；无 `/data1` 或用户服务操作。旧 FAIL、各次 focused normal/race、完整主树 argv/env/exit/日志 SHA 与源码哈希见 [JSON](files-scalar-create-panic-ownership-20261203.json)。没有进行本步吞吐 A/B，完整 Multi-Writer 验收、当前正式旧/新比较、外部迁移与物理资格保持 OPEN。
