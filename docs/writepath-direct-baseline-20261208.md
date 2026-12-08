# direct 固定 raw 写 micro 基线（2026-12-08，当前 HEAD）

目的：在实现 group commit 之前，固定一份**当前源码**的同口径 micro 数值，避免
把 2026-11-29 的旧窗口数值当成今天的基线。它不是 old/current 资格测试，也不是
正式性能结论。

绑定：源码 `5574fb4c`（本文件提交前一个提交），`CGO_ENABLED=0 GOWORK=off`，
Linux amd64，Intel Xeon Gold 6336Y @ 2.40GHz，`TMPDIR` 与数据只在
`/srv/compactfs-xfs/disk4/cpfs-goal-20261208/hotpath-tmp`。

```text
TMPDIR=/srv/compactfs-xfs/disk4/cpfs-goal-20261208/hotpath-tmp \
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -run '^$' \
  -bench '^BenchmarkDirectFixedRawWriteMiss$' -benchtime=200x -count=3 -benchmem
```

两轮结果（4 KiB）：

```text
round1: 2,354,136 / 2,312,817 ns/op  (另有 1,024B: 2,448,009 / 2,373,136 / 2,292,127)
round2: 2,261,608 / 2,148,911 / 2,226,630 ns/op
```

两轮 4 KiB 中位约 **2.22–2.33 ms/op**，约 657–744 KB/op、2,478–2,501 allocs/op。
2026-11-29 同一 benchmark 在 `c4084307` 记录的是 1.635 ms/op
（见 [hotpath 审查](multiwriter-writepath-hotpath-audit-20261129.md)）。

## 如何解读（约束）

- **不能**把这 35–40% 的差值直接称为回归：两次测量相隔 9 天、共享宿主负载不同，
  历史记录本身也禁止跨窗口比较绝对值。
- 要判定回归/优化，必须在**同一窗口**、同一宿主、交替运行两个源码构建的
  benchmark，做配对 A/B（至少 3 对，报告每对方向与中位）。这是 group commit
  之前的第一步。
- 该 benchmark 是进程内 direct 固定 raw 写 miss 的 fixture，覆盖 begin/prepare/
  上传/发布/metadata commit/Sync 边界；不代表 FUSE、跨机、掉电或正式吞吐。
- 没有关闭 Sync、没有改变 quorum/RF3/Lease/CAS，也没有新卷格式或配置项。

## 下一步

1. 用两个源码构建（例如 `c4084307` 与当前 HEAD）在同一窗口做配对 A/B，确认差值是
   宿主负载还是源码变化。
2. 若确认为源码变化，按 server-side 分段（Authority 命令、JSON、Sync、分配/GC、
   direct 上传/发布）定位；否则以当前数值为 group commit 的 before 基线。
3. group commit 设计只允许合并同一持久化设备的 fsync 窗口，返回前必须完成该批
   `Sync`，失败不能由同批其它成功掩盖。

