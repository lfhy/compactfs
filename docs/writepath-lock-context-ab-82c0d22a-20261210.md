# 写路径锁轮询 A/B：固定 1ms tick 不是 10k c8 主瓶颈（2026-12-10）

## 目的与范围

`docs/pprof-runtime-sampling-20261210.md` 之后，block/mutex profile 出现了两类等待：

- `files.lockContext` 使用固定 1ms `TryLock` 轮询；
- `Server.mu` 在 direct 请求和 create/publish 路径上出现长时间释放等待。

本实验只验证第一个、最小且独立的候选：把 `lockContext` 的固定 1ms 轮询改为
25µs 起步、翻倍到 1ms 上限的自适应等待，并让 `Server.Close` 复用同一实现。
它不改变锁序、租约、Sync、RF3、CAS、卷格式或确认边界。

这是同宿主 loopback 诊断，不是正式性能或跨机证据。

## 方法与源码

- 基线：clean `82c0d22a`，独立 detached worktree。
- 候选：同一父提交上的临时 clean worktree，只包含 `lockContext` 与
  `Server.Close` 的轮询改动及 `TestLockContext`；临时提交 `53d80a42`。
- 矩阵：`--profile writepath --writepath-files 10000 --writepath-writers 8`，
  10,000 个 4 KiB 新文件，8 个独立 SDK writer 进程。
- 每个 run 使用 fresh 三 Meta + 三 RF3 Data，隔离根均在
  `/srv/compactfs-xfs/disk4`。
- 两组交替顺序：baseline → candidate → candidate → baseline。

## 结果

| 组 | wall (s) | p50 (µs) | p95 (µs) | p99 (µs) | 失败 | ELF SHA-256 |
|---|---:|---:|---:|---:|---:|---|
| base-1 | 79.300 | 49,625 | 76,719 | 93,519 | 0 | `63bca73e...` |
| base-2 | 78.408 | 48,652 | 76,719 | 91,686 | 0 | `63bca73e...` |
| cand-1 | 78.906 | 48,652 | 83,043 | 101,228 | 0 | `fcba3948...` |
| cand-2 | 78.531 | 48,652 | 81,414 | 95,390 | 0 | `fcba3948...` |

中位数：

- wall：78.854s → 78.719s，约 **+0.17%**；
- p50：49,139µs → 48,652µs，约 **-0.99%**；
- p99：92,603µs → 98,309µs，约 **+6.2%（变差）**。

四轮都 `success=true`、`failures=0`；RF3 seed checkpoint 对 20,000 个后端对象
路径做三份 SHA-256 关联并通过。该 checkpoint 只覆盖显式 seed 数据，不是逐次
写回执或持久性证明。

## 证据

| run | 根 | report SHA-256 |
|---|---|---|
| base-1 | `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-ubazb3xn` | `710400c74c57d9fb7ccc7198078e7e3640ec5cc5a404adc392fd30b4de6cbea0` |
| base-2 | `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-utzuz_vr` | `e305f6a7662e9fe72ba8075237aedab2461d90ab3c9508fbda39ec71d624cac2` |
| cand-1 | `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-4y255r5t` | `f48c570dd1f7b15968e4634c9925aaa7357119ca198600db202454eef29ba676` |
| cand-2 | `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-6uo83b7d` | `0477db09e6da8414e0b5b070fec88f5015364e84247cb1e30a57d5c0546e7ef3` |

候选代码的测试门禁：

- `TestLockContext` `-count=10` PASS 0.575s；
- focused race `-count=3` PASS 1.251s；
- `fs/cluster/files` 全包 PASS 136.115s；
- `go test -p=2 ./...`、`go vet ./...`、纯 Go build PASS。

## 结论与回退

固定 1ms 轮询确实增加了 hand-off 延迟，但把它改为自适应短等待没有带来可重复
的 wall/吞吐收益，p99 反而变差。因此候选已回退，工作树恢复到 clean
`82c0d22a`；不保留该改动，也不声明性能改善。

下一步不再围绕轮询 tick 做微调，而是处理 profile 显示的真正结构问题：
`tryLegacyDirect` 和 whole-file publish/close 在持有 `Server.mu` 与文件锁时执行
external snapshot、Authority range、RF3 publish 和 native close。若要继续，必须
先证明安全的 lease/file pin、会话关闭与 Quiesce 竞态，再做 crash-prefix 和同
ELF A/B。

同宿主、同机 loopback 证据；跨机、物理掉电、24h 与正式性能仍 OPEN。

