# 4 KiB direct 写的 bbolt 提交归因（2026-12-08）

基线：`main` `3786f1d0`。本记录只做归因，不改生产代码、Sync 边界、RF3、
Lease/Fencing 或卷格式。

## 方法

- 预编译测试二进制：`CGO_ENABLED=0 GOWORK=off go test -c -o /tmp/compactfs-files.test ./fs/cluster/files`
- 隔离数据目录：`/srv/compactfs-xfs/disk4/writepath-attr-1796725041`，通过 `TMPDIR` 交给
  `BenchmarkDirectFixedRawWriteMiss/bytes=4096`。
- `strace -f -y -e trace=fdatasync,fsync`，`-test.benchtime=40x`。
- 本轮宿主窗口：40 次迭代、`6,977,642 ns/op`。该绝对值只用于同次归因，不能与历史
  A/B 窗口比较。

## 计数结果

40 次 4 KiB direct 写：

| 文件 | `fdatasync` | `fsync` | 折算 bbolt 提交（每次提交 2 次 `fdatasync`） |
|---|---:|---:|---:|
| `meta.db`（namespace） | 95 | 3 | ≈ 1.19 / 写 |
| `index.db`（placement） | 78 | 4 | ≈ 0.98 / 写 |
| 成员/迭代目录 | — | 6 | 目录同步，≈ 0.15 / 写 |

- 没有 Data 文件的 `fdatasync`：该 micro 的 RF3 Data 是 `backend.NewMemory()`，
  所以这里只归因 Meta 本地 bbolt，不包含 RF3 数据盘持久化。
- 总计 `fdatasync` 173、`fsync` 13。

## 源码审计

- `fs/meta/bolt.go` 的 `BoltEngine.Update` 已经把独立调用者排入 `e.updates`，
  由 `commitUpdates` 在短窗口内合并进**一个** bbolt `Update`。同步调用者会作为
  屏障先吸收已排队工作，但不会为自己额外引入 batch timer。
- 因此单写 micro 的 `meta.db` ≈ 1 次提交不是“每次写被拆成两次提交”的浪费；
  并发写入时同一窗口内的多个调用者已经共享一次提交与一组 `fdatasync`。
- `index.db` 的 ≈ 1 次提交来自 placement 自己的提交路径；它与 `meta.db` 是不同
  文件、不同持久化单元，不能靠“少调用一次 `Update`”合并成一次 fsync。

## 对下一步的含义

1. 先前笔记里的“每次写 `meta.db`/`index.db` 各约 2 次 bbolt 提交”应修正为
   **各约 1 次提交（各约 2 次 `fdatasync`）**；不存在可直接删除的整次提交。
2. 剩余可优化面是**并发窗口内的 group commit 比例**与 `meta.db` 多出的
   ≈0.19 提交/写，不是关闭 Sync 或把两个数据库当成一个事务。
3. 下一步应做 matched 并发 A/B：固定同一 binary，比较 1/8/32 writers 下的
   commit 数、`fdatasync` 数与 p50/p99；只有确认 batching 比例、并保持
   SIGKILL/重开读回不变，才考虑代码改动。

## 边界

同宿主、同 kernel、disk4 XFS/NVMe、Memory Data；不是 RF3 数据盘基准，不是
跨机、掉电或正式性能资格。

