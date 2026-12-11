# Mixed profile 的 Meta publish-close A/B 接线（2026-12-11）

本步基于 clean `6fd3ceed`，只修改 benchmark 编排与静态测试；产品代码、卷格式、
Authority/FSM、RF3、Sync、lease/fence/CAS 和确认边界均未改变。
`/data1` 未触碰，测试数据未新增。

## 1. 目标

all-target mixed pprof 已把 10,000×4 KiB、24 direct + 8 FUSE 的长尾定位到共享
Meta ordered apply 与本地 bbolt 持久化路径，而不是 mount CPU 或单个 mount 锁。
已有 adaptive publish-close 只在 `writepath` profile 接通，因此 mixed A/B 无法在同一
生产代码路径上验证 off/auto。

本步把同一已存在、默认关闭的服务端 scalar final 调度选项接到 mixed 的每个 Meta，
并让 mixed 报告记录实际模式；FUSE 客户端本身仍是独立的 Create→Write→Sync→Close，
不是 whole-file coalescing。

## 2. 变更

- 新增 `PUBLISH_CLOSE_PROFILES = ("writepath", "mixed")`。
- `writepath` 的 group-commit / deferred-native-WAL 权限保持不变；publish-close
  只在 `writepath` 与 `mixed` 接受。
- `Benchmark.start_cluster` 对上述两个 profile 的每个 Meta 追加
  `--publish-close-coalesce-auto` 或
  `--publish-close-coalesce-window 2000us`；默认 off 不追加参数。
- `plan_mixed()` 新增 `meta_publish_close_coalesce`，记录
  `off|auto|window`、显式窗口、auto 固定内部 5 ms、K=8 上限及边界说明。
- `whole_file_coalescing` 仍明确为 off，并说明 direct/FUSE 两条客户端路径保持分离。
- 显式窗口范围仍为 0..5000 µs；auto 与显式窗口仍然互斥；`fuse`、`smoke` 等
  未声明 profile 继续 fail closed。

## 3. 验证

```bash
PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/benchmark-multiwriter_test.py
```

结果：92 tests PASS，EXIT=0。新增覆盖：

- mixed 默认 off 且 plan 包含完整调度状态；
- mixed auto 与显式窗口的 Meta argv 绑定；
- mixed 下 auto/window 互斥；
- `smoke`、`fuse` 继续拒绝 publish-close 选项；
- writepath 既有 default/auto/window 测试保持通过。

提交前门禁：

- `CGO_ENABLED=0 GOWORK=off go test ./...` PASS；
- `CGO_ENABLED=0 GOWORK=off go vet ./...` PASS；
- `CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .` PASS；
- 本步不修改 Go 文件，gofmt 无待处理输入；`git diff --check` PASS。

## 4. 尚未形成的资格

本步不是性能结果。下一步必须以 clean 构建的同一 runner ELF，在 fresh
三 weighted Meta + 三 RF3 Data loopback 集群上按 off/auto/auto/off 顺序运行
mixed d24/f8 10,000×4 KiB；每格要求：

- 0 failures、10,000/10,000 全量读回；
- direct 7,500/7,500 `combined` + `durable_closed`；
- 两条 lane 测量区间重叠；
- 三 Data 的 RF3 对象路径/正文 SHA 关联；
- mount、进程、端口全部释放；
- 分别报告 wall、stage/files/s、direct/FUSE p50/p95/p99。

任一侧退化则不保留优化推荐，默认继续 off。即使在当前宿主通过，仍不能宣称
跨物理机、物理掉电、torn write、24h、正式性能或生产默认收益。

