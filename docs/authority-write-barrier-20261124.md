# Authority 写 barrier 优化实测

2026-11-24 的两个独立提交收紧了写路径：`ce7d9ed` 的 HashiCorp
`hashicorpTransact` 保留 `VerifyLeader` quorum heartbeat、term/active 水位检查和
`ProposeInTerm`，去掉每次写入前只等待本地 FSM 的重复 `ReadBarrier`；`335460e` 对
weighted `weightedTransact` 做同样处理，当前 term 的加权多数 append 与本机 Apply
仍由 `ProposeInTerm` 完成。`Check`/`ViewBarrier`、leader activation、Apply 失败重放和
确认边界没有改变。

## 真实 weighted 小矩阵

后测在 `/srv/compactfs-xfs/disk4` 的独立目录运行，源码为 `335460e`，拓扑是
1 Gateway、1 Auth、3 weighted Meta voter、3 RF3 Local Data，Gateway proxy、单独一个
Go writer、backend sync、256 B write/random-write 和 64 B append、每个 measured stage
1000 次。报告 `success=true`，所有 measured stage `1000/1000` 成功，清理后没有本次
CompactFS 进程残留。

| 报告 | random_write | append | write | SHA-256 |
| --- | ---: | ---: | ---: | --- |
| 优化前 `ce7d9ed`，`cpfs-barrieropt-current-1k.json` | 66.894 | 56.017 | 60.995 | `47eb866530535fbde6cad78948f60f8c8ebc10246eac982a9ea3c1b3bc1b9ce8` |
| 优化后 `335460e`，`cpfs-weightedbarrier-current-1k.json` | 72.705 | 59.853 | 66.990 | `eb36f9ca4908ada726bff9b8db9720531a585e2056678df471f893e39158a76d` |

该单轮同机样本的观察变化约为 random_write **+8.69%**、append **+6.85%**、write
**+9.83%**。报告、summary 和 artifact manifest 原件保留在同一 disk4 目录；这不是
正式 old/current 资格，也不代表跨物理机、掉电或无宿主竞争的性能。HashiCorp 专项
三进程 mTLS 回归确认写入和故障转移语义，未把该 weighted 小矩阵当作 HashiCorp
吞吐结论。

验证：Authority 普通测试、`CGO_ENABLED=1 GOWORK=off go test -race
./fs/cluster/authority`、整仓 `CGO_ENABLED=0 GOWORK=off go test ./...`、`go vet
./...` 和纯 Go trimpath build 均通过。
