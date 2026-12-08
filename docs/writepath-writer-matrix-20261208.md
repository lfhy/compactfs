# 4 KiB direct 写的 1/8/32 writer bbolt 合并矩阵（2026-12-08）

基线：`main` `54b957d2`（本轮无生产代码、Sync、RF3、Lease/Fencing 或卷格式改动）。
本记录回答上一份归因留下的问题：并发 writer 增加时，bbolt 提交是否真的合并。

## 方法与边界

- 新 benchmark：`BenchmarkDirectConcurrentRawWriteMiss/writers={1,8,32}`
  （[`fs/cluster/files/raw_preprobe_test.go`](../fs/cluster/files/raw_preprobe_test.go)）。
  每个 writer 独占一个 fixed/raw 文件，顺序向相隔 64 KiB 的新偏移写 4 KiB，
  所以每次都是 chunk miss；Data 副本在内存，`meta.db`/`index.db` 是真实 bbolt。
- 预编译：`CGO_ENABLED=0 GOWORK=off go test -c -o .../files.test ./fs/cluster/files`。
- 隔离根：`/srv/compactfs-xfs/disk4/writepath-matrix-20261208`，通过 `TMPDIR` 交给
  每个 writer 档；不写 `/data1`。
- 计数：`strace -f -y -e trace=fdatasync,fsync`，`-test.benchtime=25x`，每个 writer
  25 次写（总计 25/200/800 次）。
- 延迟/吞吐：同 binary、同 host 窗口，无 strace，`-test.benchtime=25x -test.count=3`，
  取三次中位。
- 边界：同宿主、单 Meta 进程、进程内 HTTP fixture、Memory RF3 Data。它证明的是
  **同一个 bbolt 引擎的提交合并行为**，不是多进程 RPC 延迟、RF3 磁盘、跨机、
  掉电或正式性能资格。

## 原始计数（每次 bbolt 提交 = 2 次 `fdatasync`）

| writers | 计时写 | 另加 CreateData | meta.db fdatasync | index.db fdatasync | meta 提交 | index 提交 |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 25 | 1 | 63 | 51 | 31.5 | 25.5 |
| 8 | 200 | 8 | 444 | 280 | 222.0 | 140.0 |
| 32 | 800 | 32 | 1739 | 926 | 869.5 | 463.0 |

## 折算与结果

按“创建每个文件各产生一次 meta/index 提交”扣除 setup 后的保守折算：

| writers | 计时写 | meta 提交/写 | index 提交/写 | ns/write（中位） | p50 | p99 | writes/s |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 25 | 1.26 (1.21) | 1.02 (0.98) | 2.26 ms | 2.06 ms | 3.33 ms | 443.5 |
| 8 | 200 | 1.11 (1.07) | 0.70 (0.67) | 1.11 ms | 7.49 ms | 22.42 ms | 900.5 |
| 32 | 800 | 1.09 (1.04) | 0.58 (0.56) | 0.82 ms | 20.03 ms | 74.39 ms | 1221 |

括号内为扣除 CreateData 后的值；不扣除也不改变结论。

## 结论

1. **placement(`index.db`) 的 bbolt 合并随 writer 数明显增长**：每次写从约 1 次提交
   降到约 0.56 次，说明短窗口内的独立调用者确实共享事务。
2. **namespace(`meta.db`) 几乎不随 writer 数合并**：约 1.26 → 1.09 次提交/写。
   这是确认即持久路径上的 mapping 提交，每次写至少要有一次自己的持久提交；
   32 writer 下仍未出现“显著共享一次提交”。
3. 聚合吞吐从 443.5 到 900.5、1221 writes/s（约 2.03×、2.75×），但 p50/p99 随
   排队上升（2.06 → 20.03 ms，3.33 → 74.39 ms）。这是控制面排队，不是数据盘。
4. 因此“把 bbolt 批窗口调大”不是当前正确的优化：它不会减少已确认写所需的
   mapping 提交，只会增加确认延迟风险；更不能靠关闭 Sync 换吞吐。
   下一步若要继续写路径优化，应先定位 meta 多出的 0.04–0.21 次提交/写
   （lease/水位/额外 Update），并且任何改动都要保持确认即持久与 RF3。

## 复现

```bash
WROOT=/srv/compactfs-xfs/disk4/writepath-matrix-20261208
CGO_ENABLED=0 GOWORK=off go test -c -o "$WROOT/files.test" ./fs/cluster/files
for n in 1 8 32; do
  mkdir -p "$WROOT/tmp-w$n"
  TMPDIR="$WROOT/tmp-w$n" strace -f -y -e trace=fdatasync,fsync -o "$WROOT/strace-w$n.log" \
    "$WROOT/files.test" -test.run '^$' \
    -test.bench "BenchmarkDirectConcurrentRawWriteMiss/writers=$n\$" -test.benchtime=25x
done
```

原始 strace、benchmark 输出和 ELF 校验值保留在隔离目录中，不提交。

