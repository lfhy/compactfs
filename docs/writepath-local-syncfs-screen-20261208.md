# Local 写路径 syncfs group commit 筛选（NOT ADOPTED，2026-12-08）

基线：`fba95e25`，工作树干净；候选只在工作树中试跑，没有提交。目标是在
`backend.Local` 的 `Put` 中把并发临时文件的 `fsync` 合并为一次 Linux
`syncfs`，每个调用仍必须在同一批 flush 返回后才 rename/目录同步并返回，
不改变“确认即持久”。

## 候选

- 每个 `Local` 一个 `fileSync` 代次协调器：第一个调用者直接执行原 `file.Sync()`，
  所以串行写没有额外计时器；批内到达者等待下一次代次。
- 一批超过一个文件时，在 Linux 打开 `Local.Root` 并对该文件系统调用
  `unix.Syncfs`；批内任一临时文件与 Root 不在同一 `st_dev` 时退回逐文件
  `Sync`，不用 root 的 flush 冒充覆盖挂载点。
- 非 Linux 一律逐文件 `Sync`。批内错误传给整批，不释放任何未覆盖的调用。
- 失败/取消/未知结果语义不变；候选没有进入生产源码、wire、卷格式或 CLI。

## 实测

隔离根：`/srv/compactfs-xfs/disk4`（NVMe，`nvme0n1`）。4 KiB payload，
`backend.Local.Put`，同一窗口 `go test ./fs/backend -bench`：

```text
writers=1  batch=false  440,321 ns/op
writers=1  batch=true   340,643 ns/op   (预期同一次 fsync，差异按窗口噪声看)
writers=32 batch=false  126,278 ns/op   (200 ops)
writers=32 batch=true   127,114 ns/op   (200 ops)
writers=32 batch=false  100,020 ns/op   (2000 ops)
writers=32 batch=true   125,364 ns/op   (2000 ops)  +25.3%
```

32 并发、2000 次时 `syncfs` 比逐文件 `fsync` 慢约 25%。在这台 XFS/NVMe 上，
`syncfs` 遍历整个文件系统的成本高于合并的小文件 flush；没有出现预期的
“一次 flush 替代 32 次”的收益。单写者的两个数不能当作提速，因为候选在批大小
为 1 时执行的仍是原 `file.Sync()`。

## 结论

**不采纳**，候选源码与测试已从工作树撤回，主树没有留下字段、选项或测试旋钮。
不把这次负结果解释为 group commit 在所有文件系统都无效；它只说明在当前
XFS/NVMe、单文件 4 KiB、`Local.Put` 布局下，`syncfs` 不是可用实现。后续若再
做写路径 group commit，必须先给出不依赖全文件系统遍历的持久化原语或新的
测量证据，不能重复本候选。

本次不改变 RF3、Sync、lease/fencing、native metadata 或确认边界；同宿主、
loopback、无掉电资格。
