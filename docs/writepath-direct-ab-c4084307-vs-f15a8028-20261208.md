# direct 写 micro 的同窗口配对 A/B（2026-12-08）

目的：判定 2026-11-29 的 1.635 ms/op 与当前 HEAD 的 2.22–2.33 ms/op 之间约 40%
的差值，是源码变化还是宿主窗口差异。结论：**同窗口内两个源码构建没有差异**，
历史数值属于不同负载窗口，不能当回归。

## 方法

- 两个源码构建：`c4084307`（历史 1.635 ms/op 的同一提交）与 `f15a8028`（当前
  HEAD）。旧树用 `git worktree add --detach` 检出到
  `/srv/compactfs-xfs/disk4/cpfs-goal-20261208/ab-c4084307`，测完即
  `git worktree remove --force` 删除；只留下 benchmark 日志。
- 同一宿主、同一 `TMPDIR`（`/srv/compactfs-xfs/disk4/cpfs-goal-20261208/ab-tmp`）、
  交替运行 old→new 三轮，每轮 `-benchtime=200x -count=1`，只看
  `bytes=4096` 子基准，`CGO_ENABLED=0 GOWORK=off`。

```text
for round in 1 2 3; do
  for tree in <old-worktree> /root/compactfs; do
    (cd "$tree" && TMPDIR=/srv/compactfs-xfs/disk4/cpfs-goal-20261208/ab-tmp \
     CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -run '^$' \
     -bench '^BenchmarkDirectFixedRawWriteMiss/bytes=4096$' -benchtime=200x -count=1 -benchmem)
  done
done
```

## 结果

| 轮次 | old（`c4084307`） | new（`f15a8028`） | 配对差（new 相对 old） |
|---|---|---|---|
| 1 | 2,553,297 ns/op | 2,404,864 ns/op | −5.81% |
| 2 | 2,320,449 ns/op | 2,303,460 ns/op | −0.73% |
| 3 | 2,372,727 ns/op | 2,380,008 ns/op | +0.31% |

中位配对差约 **−0.73%**，1/3 正向；两列都在 2.30–2.55 ms/op 区间，分配量同为
约 750–780 KB/op、2,500–2,509 allocs/op。

## 结论

- 现在同一窗口里新旧源码等价；2026-11-29 的 1.635 ms/op 不能与今天的 2.3 ms/op
  直接比较，**不存在已证实 40% 回归**。
- 今天的同宿主基线取 4 KiB 约 **2.3 ms/op**；这是 group commit 的 before 值，
  不是正式性能资格。
- 仍然只是进程内 direct 固定 raw 写 miss 的 micro：覆盖 begin/prepare/上传/
  发布/metadata commit/Sync 边界，不代表 FUSE、跨机、掉电或生产吞吐；没有关闭
  Sync、没有改变 quorum/RF3/Lease/CAS。

## 下一步

group commit 之前先做 server-side 分段（Authority 命令、JSON、`Sync`、分配/GC、
direct 上传/发布）拿到占比；实现只允许合并**同一持久化设备**的 fsync 窗口，
返回前必须完成该批 `Sync`，失败不得由同批其它成功掩盖，并以本次配对方法验证
“单写不退化、并发提升可重复”。

