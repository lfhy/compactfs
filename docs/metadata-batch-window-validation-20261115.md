# bbolt 元数据合批窗口验证

2026-11-15 对 bbolt 异步更新 collector 的默认等待上限做了一项端到端筛选：`100 µs` 改为 `1 ms`。窗口只影响连续异步更新的收集时间；同步更新仍立即收集当前队列并提交，遇到同步请求会结束异步收集。队列接收、RAM 发布、事务原子性、`Sync` 屏障和后台 fsync 边界均未改变。

## 实测条件

- 同一 `/data1` 上新建独立 FUSE 与 XFS 测试卷；每个样本使用 fresh 私有目录和 fresh 挂载，不触碰生产 `/cpfs`，不执行全局 drop-caches。
- raw、4 MiB chunk、local worker、bbolt、metadata backup=false；主机缓存状态按报告记录为 warm，但每个样本的 fixture、metadata、backend 和 cache 均独立创建。
- create、unlink、rename 各执行 20,000 个操作，P1/P16 两个并发度，6 轮、每个格 6 对 baseline/candidate 交错样本。准备和目录 fsync 不计入操作计时。
- 每个修改样本完成后执行 `compactfs sync --json --timeout 10m`，再卸载并检查目录、类型、权限、大小、身份和旧名字消失。

原始报告为 `/data1/cpfs-namespace-batch1ms-ab-r36/report.json`，重放脚本为 `/data1/run_batch1ms_ab_r36.py`。报告声明 `completed=true`、72 个样本，helper SHA-256 为 `5487812003f669b7c0ab8b17cd76b9d1f290bfd07d4f0dace34ce8d6a978d798`。

## 结果

表中吞吐是每对样本的中位百分比变化，p95 是每对延迟百分比变化；正吞吐和负延迟均表示 candidate 较好。

| 操作 | 并发 | 吞吐中位变化 | p95 延迟中位变化 |
| --- | ---: | ---: | ---: |
| create | 1 | +3.19% | −3.52% |
| create | 16 | +4.28% | −11.82% |
| unlink | 1 | +3.11% | −2.28% |
| unlink | 16 | +2.79% | −4.42% |
| rename | 1 | +2.05% | −5.16% |
| rename | 16 | +3.68% | −6.91% |

6 个并发/操作格的 36 个成对吞吐变化中位数均为正；p95 的 36 个成对变化在每个格的中位数均下降。每个样本的 `sync_queue_pending_jobs`、`sync_queue_errors`、`sync_raw_pending_jobs` 和 `sync_dirty_bytes` 均为 0，`compactfs sync` 约 9.4–10.1 ms。baseline 二进制 SHA-256 为 `3c0b0df92c8e761495fbfd4a121bf7b6cc4a888f42e369635d3c376987e66157`，candidate 为 `b695ef50115a602ced4007b081c41d73e4d2c30e4ac14b245a3316ac9ee4fdce`。

因此主线采用 1 ms 默认窗口。它是稳定但幅度有限的 bbolt mutation 改善，不能抵消 FUSE bridge 请求/回复和 bbolt 串行事务与 XFS 的整体差距，也不构成 XFS parity。扩大异步收集等待可能让单个异步更新多等待最多 1 ms，但不改变调用方的接收确认、RAM 可见性或 `compactfs sync` 持久化确认边界；已接收但尚未同步的更新仍由既有队列和 `Sync` 规则负责。

## 回归范围

`CGO_ENABLED=0 GOWORK=off go test ./fs/meta` 与 `CGO_ENABLED=1 GOWORK=off go test -race ./fs/meta` 均通过。完整测试、vet 和构建在合入后重新执行；本报告只记录真实 FUSE/XFS A/B，不把 RAM 微基准或 profile 数字当成端到端结论。
