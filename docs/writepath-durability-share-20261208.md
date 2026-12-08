# 写路径：控制面与数据落盘占比（4 KiB direct，2026-12-08）

基线源码 `f8304693`（`563f5d75` 的复盘提交之上，产品代码未变），
`CGO_ENABLED=0 GOWORK=off`，同一台宿主机、同一个 16 秒窗口内先跑内存变体再跑磁盘
变体。数据只写
`/srv/compactfs-xfs/disk4/cpfs-goal-20261208/directdisk-20261208b`。

## 为什么要做这个测量

`BenchmarkDirectFixedRawWriteMiss` 的三个 Data 副本是 `backend.NewMemory()`
（`fs/cluster/files/direct_test.go:64`），RPC 是 loopback `httptest`，只有元数据落
本地 bbolt。因此它给出的 ~2.5 ms/op **不含数据盘 fsync**，不能直接作为 group
commit 的 before 基线。新增的
`BenchmarkDirectFixedRawWriteMissDisk` 保持完全相同的控制面，只把每个 Data 节点
换成 `backend.Local`（CreateTemp → write → fsync → rename → 目录 fsync → 描述符
不可变发布），用同窗口相减得到落盘份额。

## 结果

```text
BenchmarkDirectFixedRawWriteMiss/bytes=4096-96      528   2491290 ns/op   2475 allocs/op
BenchmarkDirectFixedRawWriteMiss/bytes=4096-96      601   2503671 ns/op   2455 allocs/op
BenchmarkDirectFixedRawWriteMiss/bytes=4096-96      546   2444591 ns/op   2454 allocs/op
BenchmarkDirectFixedRawWriteMissDisk/bytes=4096-96  410   3172363 ns/op   2525 allocs/op
BenchmarkDirectFixedRawWriteMissDisk/bytes=4096-96  422   3068080 ns/op   2520 allocs/op
BenchmarkDirectFixedRawWriteMissDisk/bytes=4096-96  405   3156588 ns/op   2519 allocs/op
```

| 轮次 | 内存 Data（控制面） | 磁盘 Data（控制面+落盘） | 落盘增量 | 增量占比 |
|---|---|---|---|---|
| 1 | 2.491 ms | 3.172 ms | +0.681 ms | +27.3% |
| 2 | 2.504 ms | 3.068 ms | +0.564 ms | +22.5% |
| 3 | 2.445 ms | 3.157 ms | +0.712 ms | +29.1% |
| 中位 | 2.491 ms | 3.157 ms | +0.681 ms | +27.3% |

块大小 1 KiB 的内存变体为 2.522–2.628 ms，与 4 KiB 基本相同，进一步说明固定成本在
控制面而不在字节量。

## 结论

1. 三副本数据落盘（含每个副本两次不可变发布：描述符 + 对象）在当前实现里约占一次
   4 KiB direct 写的 **22–29%**，中位 +0.68 ms。这是 group commit 理论上最多能碰到的
   上限；即使把三次 fsync 完全合并，也拿不到 2× 级别的收益。
2. 剩下 ~2.5 ms 是控制面：每 op 2,450+ 次分配、JSON 编解码 16.6%（profile cum）、
   GC 15%、以及 direct commit 里至少三次 `ExternalVersion` 全量哈希。
3. 因此顺序必须是：先削减控制面固定成本，再评估落盘合并；先做 group commit 会把
   复杂度押在只占 1/4 的段落上。

## 分配画像（同 HEAD，内存变体 398 op）

`go test -bench 'DirectFixedRawWriteMiss/bytes=4096$' -memprofile` 在 disk4 记录：
1,018,484 B/op、2,486 allocs/op。`alloc_space` 前几名：

| 站点 | flat | cum |
|---|---|---|
| `fs/meta.cloneEntry` | 12.46% | 12.46% |
| `encoding/json.Marshal` | 12.29% | 23.34% |
| `bytes.growSlice` | 10.06% | 10.06% |
| `core.ExternalVersion` | 7.33% | 26.96% |
| `io.ReadAll` | 5.46% | 5.46% |
| `fs/meta.(*Namespace).Modify` | 1.57% | 17.57% |

因此下一刀不是“少做一次 fsync”，而是：

1. 降低每次提交的 `ExternalVersion` 次数（当前至少三次全量 entry 编码 + SHA-256）；
2. 评估 `ExternalVersion` 自身的临时对象（`refs`、`xattrs`、manifest 拷贝、
   `json.Marshal` 缓冲），任何替换必须产出**逐字节相同**的版本串，否则会造成滚动升级
   期间的版本误判；
3. `cloneEntry` 与 `Namespace.Modify` 的隔离拷贝是正确性要求，只能在证明调用方
   不共享可变切片后缩减，不能为了分配数去掉。

## 验证

- `gofmt` 无输出；`go test ./fs/cluster/files` 112.679s PASS；
  `go test ./...` 54 个包 PASS（exit 0）；`go vet ./...` 与
  `CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .` 通过。
- 第一次全量跑时 `fs/cluster/gateway` 的
  `TestGatewayPartitionHealsToHighestObservedLeaderTerm` 在负载下失败一次
  （`503 service lease unavailable`）；该包单独 `-count=5` 与随后的全量跑均通过。
  这是与本次改动无关的时序敏感用例，已记录为观察到的 flake，没有删除或改写。

## 边界（不得外推）

- 同宿主、单进程、loopback RPC、XFS（disk4 隔离目录）、raw 4 KiB、RF3 三副本。
- 不是跨物理机、不是掉电/torn write、不是正式性能资格；不得引用为“确认即持久”的
  新证据。耐久性语义没有改动：本文件只新增了一个基准变体，产品代码路径未变。
- 内存变体与磁盘变体是按顺序（先内存）跑的，不是逐轮交错；同一窗口只能支持中位
  差的方向与量级，不能支持逐轮精确配对结论。
