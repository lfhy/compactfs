# HashiCorp Raft Go 1.25 隔离兼容探针（2026-11-24）

## 结论与范围

本次只在仓库外的隔离模块中验证了一个**较旧的兼容组合**：HashiCorp Raft `v1.7.3`、raft-boltdb/v2 `v2.4.1`、Go 1.25.0、`CGO_ENABLED=0`。真实 bbolt 日志在单节点 Raft 写入后关闭并重开，FSM 重放了第一条命令，第二进程追加第二条命令，第三进程只读检查持久化状态。

这不是 CompactFS 的 Raft 引擎集成，也不是多节点选主、网络分区、快照、日志压缩、成员变更或性能结论。它只证明这个具体依赖组合在本次环境中能够纯 Go 构建，并能用真实持久文件完成一次单节点写入、重开重放和再次追加。

本次**没有**验证审计中优先列出的 `v1.8.0` 组合。`v1.8.0` 自身要求 Go 1.25.0，但最新 `raft-boltdb/v2 v2.4.2` 要求 Go 1.26；`v1.8.0` 与较旧 store 的组合仍需单独实测。CompactFS 的 `go.mod` 未修改，现行 weighted Raft 也未迁移。

## 环境与固定版本

| 项目 | 实际值 |
| --- | --- |
| 日期 | 2026-11-24（Asia/Shanghai） |
| 系统 | Linux x86_64 |
| Go | `go1.25.0 linux/amd64`，通过 `GOTOOLCHAIN=go1.25.0` 显式选择 |
| 构建 | `CGO_ENABLED=0`、`GOWORK=off`、`GOTELEMETRY=off` |
| 隔离根 | `/srv/compactfs-xfs/disk4/cpfs-raft-version-probe-BiLkIryk/` |
| 模块 | `example.org/compactfs-raft-compatibility-probe`，位于隔离根下的 `probe/` |
| HashiCorp Raft | `github.com/hashicorp/raft v1.7.3` |
| Raft bbolt store | `github.com/hashicorp/raft-boltdb/v2 v2.4.1` |
| bbolt | `go.etcd.io/bbolt v1.5.0` |
| 其他显式约束 | `golang.org/x/sys v0.45.0` |
| 网络 | 仅 `127.0.0.1` 的临时 TCP 端口；无外部服务 |
| 数据 | 单节点 bbolt 状态 `state/raft.db`，32 KiB |

探针的 `go.mod`/`go.sum` SHA-256 分别为：

```text
00f8256d0643c6c7593f7f9b2f061687ccc4f294bf88a47851bb021538627fe7  probe/go.mod
6eaa15cab96bffa160b3c8658392e7689a5659892b05ef3cc446e89b87977f9e  probe/go.sum
```

构建命令（在 `probe/` 中执行，输出到隔离根）：

```bash
env GOWORK=off GOTOOLCHAIN=go1.25.0 CGO_ENABLED=0 \
  GOPATH=/srv/compactfs-xfs/disk4/cpfs-raft-version-probe-BiLkIryk/gopath \
  GOCACHE=/srv/compactfs-xfs/disk4/cpfs-raft-version-probe-BiLkIryk/gocache \
  GOTELEMETRY=off go build -trimpath -ldflags='-s -w' \
  -o ../probe/raft-version-probe .
```

产品二进制 SHA-256：

```text
20b53ac953ee2815582de45530bff12004e7cf3dad91dac953429f4f495c795f  probe/raft-version-probe
```

## 真实执行

三次独立进程调用，每次使用同一个隔离状态目录：

```bash
timeout 30s ./probe/raft-version-probe -phase write   -dir ./state
timeout 30s ./probe/raft-version-probe -phase reopen  -dir ./state
timeout 30s ./probe/raft-version-probe -phase inspect -dir ./state
```

探针使用真实 `raftboltdb.BoltStore` 作为 `LogStore` 和 `StableStore`，真实 `raft.NewTCPTransport` 作为 loopback 传输，`raft.NewFileSnapshotStore` 作为快照存储，内存 FSM 记录已应用命令。`write` 阶段只 bootstrap 一个 voter；`reopen` 和 `inspect` 都从已存在的持久状态启动，不重新 bootstrap。

### 结果

| 阶段 | 进程 | 持久 term | 日志首/末索引 | 持久命令 | FSM 重放 |
| --- | --- | ---: | --- | --- | --- |
| `write` | 1 | 0 → 2 | 1..5 | `isolated-probe-command-1` | 否 |
| `reopen` | 2 | 2 → 3 | 1..9 | 两条命令 | 是（重放了第一条） |
| `inspect` | 3 | 3 | 1..9 | 两条命令 | 否（只读检查） |

三个进程均以 0 退出；`reopen` 检查了第一条命令确实被 FSM 重放后才追加第二条；`inspect` 检查了 term 和完整命令前缀未变化。持久状态 `state/raft.db` SHA-256：

```text
8e04345703b61fbac7f3c4413cb34c4192ef2b66542b7d383a6b6bf667b72971  state/raft.db
```

这证明的只是：该组合能在 Go 1.25 纯 Go 构建；bbolt 的 Raft 日志和 term 能在正常关闭/重开后保留；已提交命令能进入新进程的 FSM；单节点能继续追加。它不证明崩溃掉电、torn write、fsync 失败、日志压缩、快照安装、成员变更、多节点 quorum 或 leader 故障转移。

## 复现与恢复

要重新运行，使用**新的**空状态目录；`write` 阶段会拒绝已有 Raft 状态，避免把第二次 bootstrap 误当成恢复：

```bash
fresh=/srv/compactfs-xfs/disk4/cpfs-raft-probe-fresh-$(date +%s)
mkdir -m 700 "$fresh"
./probe/raft-version-probe -phase write   -dir "$fresh"
./probe/raft-version-probe -phase reopen  -dir "$fresh"
./probe/raft-version-probe -phase inspect -dir "$fresh"
```

若需要保留证据，复制 `probe/go.mod`、`probe/go.sum`、`probe/raft-version-probe`、`state/raft.db` 及三阶段 stdout；不要复制任何临时凭据。删除隔离根属于独立的清理动作，必须先确认没有进程持有其中的文件。

## 与 CompactFS 的边界

- 该探针没有导入 `fs/cluster/authority`、`fs/cluster/consensus` 或 `utils/raft`，没有打开 `weighted-raft.db`。
- 没有改变 CompactFS 的 `go.mod`、卷格式、`CPFSAO01`、`CPFSAUR1` 或应用 WAL。
- 旧 weighted 组不能因为本探针成功而原地切换为 HashiCorp/etcd Raft；仍需版本化 engine ID、fresh equal-weight/single-voter 组、source-neutral 离线迁移和回滚演练。
- 本探针不提供性能数据；单节点单次操作不能用于比较 Raft 引擎吞吐或延迟。

## 环境修正记录

第一次 `go mod tidy` 把隔离 `GOPATH`/`GOCACHE` 放在模块根内，Go 将缓存中的模块路径误判为当前模块的导入路径，报 `should not have @version`。随后只把模块文件移到 `probe/` 子目录，缓存仍留在隔离根，未修改系统 Go 配置、`GOPROXY` 或仓库 `go.mod`；重新执行 `go mod tidy`、构建和三阶段探针均成功。

