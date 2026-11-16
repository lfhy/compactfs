# Native 元数据合批窗口验证

2026-11-16 对 Native 元数据引擎的异步更新收集窗口做了真实挂载 A/B：默认值由 100 µs 调整为 1 ms。窗口只影响已进入有界异步队列的回调收集；同步更新仍立即收集已排队工作，队列接收后才发布 Namespace RAM，WAL 写入、失败毒化、回调所有权和 `compactfs sync` 屏障均未改变。

## 测量条件

- 同一 `/data1` 上使用独立 fresh FUSE 挂载、Native 元数据、raw 数据、4 MiB chunk、local worker、`writeback=false`、`kernel_metadata_cache=true` 和 `metadata-backup=false`。
- 每个样本在新目录创建 20,000 个文件，分别使用单线程和 16 线程；准备、目录创建和挂载不计入操作时间。每个挂载完成后执行 `compactfs sync --timeout 10m`，再正常卸载。
- 12 个挂载按 baseline/candidate 交错排列，各 6 个样本。原始结果为 `/data1/compactfs-batchwindow-ab.json`，SHA-256 为 `3aeca5fe5597cad879966bad966c7bbfcb8fddaf0d94b68ae5172ef39416b334`。
- baseline 二进制 SHA-256 为 `9ae7ebdbe10ec814042647642dbeed266cf592f50fe27808dd0b16258e5b3ddb`；candidate（二进制仅将窗口改为 1 ms）SHA-256 为 `cbf06c12ca5bed2e7c403a681aa019b76ce4b56e31bbd6fbc483baeb702dad2e`。

## 结果

| 并发 | baseline 吞吐中位 | candidate 吞吐中位 | 吞吐变化 | p95 变化 |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 13,619.97 ops/s | 14,057.93 ops/s | +3.22% | −2.31% |
| 16 | 17,556.61 ops/s | 17,821.24 ops/s | +1.51% | −2.24% |

所有样本操作错误为 0，`compactfs sync` 成功且挂载正常卸载。P16 的逐对结果包含正负波动，因此采用中位数作为有限收益证据；这项变化没有消除 FUSE `/dev/fuse` 读写和 go-fuse 调度造成的主要差距，也不是 XFS 达标结论。

## 验证范围

本步运行 `CGO_ENABLED=0 GOWORK=off go test ./fs/meta`、完整纯 Go 测试/vet/build，以及 `CGO_ENABLED=1 GOWORK=off go test -race ./fs/meta`。Native 队列取消、失败重试、同步 barrier 和重开恢复测试保持原样。
