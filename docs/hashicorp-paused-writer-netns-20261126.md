# HashiCorp 暂停 writer 的真实 netns fencing 回归

本步只增加产品进程回归，不修改生产代码、分布式接口、卷格式或确认边界。产品源码固定为
`e7749eb9a58d59c353d824eb6bc98b8157716d7a` 的 Git archive；测试源码以隔离目录中的
`test-source.patch` 和 SHA-256 绑定。生产默认仍是 weighted，HashiCorp 仍须显式选择。

## 故障与断言

入口为 `cmd/server/hashicorp_network_netns_linux_test.go` 的
`TestMetaHashiCorpNetworkIsolationNetNS`，私有 RPC/helper 在
`cmd/server/hashicorp_paused_writer_linux_test.go`。保留原有单 follower 隔离、多数派继续提交、
双 follower 丢多数派拒写，恢复后增加：

1. 在当选并通过产品 health 的 Meta 上写入 4096 B 基线；另一真实 RPC writer 为同 inode 的
   `[0,4096)` 取得持久 lease，完成 prepare、三个不同 Data 的签名 receipt 和 placement publish，
   暂不提交 namespace mapping。另一读会话必须仍读到完整基线。
2. fresh admin `writerlease.list` 核对完整旧 token：owner、session、handle、inode/range、
   epoch、fence、Expires 均与计划一致，且剩余时间至少 15 秒。
3. 拉低旧 leader 的 veth，使其无法把服务退休/会话清理复制成 release，再对复核过
   PID/starttime/root 的自有进程执行 SIGKILL，核对 killed 退出状态。
4. 其余两个节点选主。在旧 Expires 的 context 内等待真正的产品 health，再取**一次** fresh
   List：Fence 和 Epoch 必须严格前进，旧 session 的 lease 必须为空。这里不轮询 fence，
   也不等待 TTL 清理。
5. 使用 replacement handle 加完整旧 token 提交已发布引用，必须 ESTALE；随后再次完整读回
   基线。新 writer 随即在完全相同 inode/range 获得更高 fence 的完整 token，完成另一个 RF3
   publish、mapping commit 和完整读回，全程须早于旧 Expires。
6. 恢复旧 veth，按相同持久状态重开旧 Meta，并追赶到包含新 writer 提交的最新 Authority/native
   水位。

旧提交在 replacement 中没有原本的本地计划，因此 ESTALE 单独只证明旧计划被拒绝，**不声称
该请求经过了 native `Manager.Validate`**。durable fencing 的联合证据是 fresh List 的全局 Fence
推进、未到期旧 record 消失、同一范围立即重新授予及实际新 mapping 提交。生产顺序仍由
`cmd/server/meta_raft.go` 的 activation `FenceAll` 在 Files publication 前保证。

## 实际环境与结果

隔离证据根：
`/srv/compactfs-xfs/disk4/cpfs-hashicorp-paused-writer-20261126.zusv7jbs`。
TMPDIR 为 disk4 的短路径 `/srv/compactfs-xfs/disk4/t.PwcyZy`，没有访问 `/data1`。

三份真实 Meta 产品子进程各在独立 Linux netns 中，通过自有 bridge/veth 和 HashiCorp mTLS
通信；三份真实 RF3 Data 产品子进程在宿主网络通过 bridge 地址回连。Gateway 是测试进程内的
HTTP handler。这不是七份独立产品进程，也不是跨物理机环境。

| 运行 | 产品 / harness | 结果 | 旧 → activation → 新授予 |
| --- | --- | --- | --- |
| `normal-ready` | CGO=0 产品 / CGO=0 harness | PASS，package 17.665s | Fence 2→3→3；Epoch 7→8→9；lease 数 1→0→1 |
| `race-product` | CGO=1 `-race` 产品 / CGO=1 `-race` harness | PASS，package 29.953s | Fence 2→3→3；Epoch 7→8→9；lease 数 1→0→1 |
| `negative-fence` | 隔离修改的 CGO=0 产品 / 同一最终 harness | 预期 FAIL，package 19.640s | Fence 1→1；Epoch 6→6；旧 lease 仍在 |

普通/race 的新 writer 完整提交读回分别在旧 Expires 前约 27.18/25.91 秒完成。上述秒数是本机
功能测试用时和期限余量，不是吞吐或故障恢复 SLA。

产品 SHA-256：

| 文件 | SHA-256 |
| --- | --- |
| `compactfs-pure` | `c840e38ee74fe2b4330f7266ac1e3c2dd4b9cc0e9f18e224c333122deb1a9e26` |
| `compactfs-race` | `e3c6ea9973371baeaeb8f1fd2ec5512badd2389136cac417543db45a786a9380` |
| `compactfs-negative` | `4283fd6f4c7956a701e04902fc571c8a505077a7474c4bce7880341111709d27` |

负控只在 `leases.SnapshotState().Fence == 0` 时调用 activation FenceAll，保留初始化，跳过后续
activation 的 fence；其余产品代码相同。replacement 已通过产品 health，仍在旧 Expires 前约
27.92 秒保留原 record，因此最终 harness 在严格 Fence/List 断言处失败。
`negative-product.patch` SHA-256 为
`0479ad0d08c1ce5517bc460fd7739f4f522f2d22962e8776620124d6f8a23050`。
负控只存在于隔离 archive，主工作树从未临时取消 FenceAll。

早期两次 fixture 失败保留为 `normal-netns.*` 和 `normal-final.*`：第一次给已带 scheme 的
leader endpoint 再加 `http://`；第二次在 Authority.Active 可见、Files 尚未 publication 时过早
取 List。最终使用 `addresses[index]` 构造 endpoint，并先等待检查 active Files、当前 quorum 和
Data ready 的产品 health，再取一次 List。未删测试、未放宽 Fence/期限断言。

各轮前后 namespace 均为空、10.252/24 路由清零、自有产品进程均为零；原有 `vmbr83`、`virbr0`
保持原状。保留证据目录和其中的短期身份，不向仓库复制原始带身份日志或凭据。

## 复现与提交门禁

先准备一个新的 disk2/disk4 隔离根和纯 Go 产品二进制，确保没有其他使用固定 10.252/24 子网的
测试并发执行；不改宿主已有 bridge、挂载或服务。普通 gate 的环境与命令：

```bash
CGO_ENABLED=0 GOWORK=off TMPDIR="$SHORT_DISK4_TMP" \
COMPACTFS_META_HASHICORP_NETNS=1 \
CPFS_META_RESTART_BINARY="$ISOLATED_ROOT/compactfs-pure" \
CPFS_META_HASHICORP_PROCESS_WORK_ROOT="$ISOLATED_ROOT/normal-work" \
CPFS_META_HASHICORP_NETNS_KEEP=1 \
go test ./cmd/server -run '^TestMetaHashiCorpNetworkIsolationNetNS$' -count=1 -v -timeout=5m
```

实际 race 轮另以 `CGO_ENABLED=1 GOWORK=off go build -race -trimpath` 构建产品，harness 同样使用
`CGO_ENABLED=1 GOWORK=off go test -race`，两轮顺序执行。隔离根的 `run-netns.py` 保存精确 argv、
前后测试源码摘要、二进制摘要、网络快照和退出状态；`verification-manifest.json` 绑定这些文件、
完整 List 证据和提交门禁。各文件 SHA-256 以该清单为准。清单 SHA-256 为
`8d37264ec7fb72127a74e0645d16b474a8c594aa48a36dfc45a65a9697bc43a9`，
测试 patch SHA-256 为
`9a6340a565147980940591311ef2783d1d0edd60377487c1fd3592d7cd2c88eb`。

提交前对两个测试文件 gofmt，受影响 `cmd/server` 普通/race、全仓 `go test ./... -count=1`、
`go vet ./...`、`go build -trimpath -o bin/compactfs .` 均通过，所有 Go 命令使用 GOWORK=off。受影响普通/race package 用时为 38.881s/42.763s；
全仓 test/vet/build 退出状态均为 0。

本报告关闭同宿主 HashiCorp 产品 paused-writer/FenceAll 的上述组合回归；native admission 的
独立注入、完整 stop/fence/start/confirm/rollback、native/WAL 迁移、生产默认 engine 切换、
跨物理机网络、物理掉电、RAID/EC 在线故障和正式旧/新性能资格仍未闭合。
