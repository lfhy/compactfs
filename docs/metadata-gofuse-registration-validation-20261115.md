# go-fuse READDIRPLUS 重复登记验证（2026-11-15）

本步采用两个与 go-fuse v2.12.1 兼容的内部快路径：稳定属性表在 `prev == child` 时不重复写入；目录 child map 已经包含同一个 `(name, child)` 且该父链仍是最新值时不重复更新 parent/child 计数。两处都发生在 go-fuse inode 锁保护下，不改变 NodeID、lookup 引用、FORGET、身份替换、父链选择或目录排序。

真实回归使用同一个新建并完成排空的 100,000 文件卷 `/data1/cpfs-candidate-bc94-20261115/baseline-volume`，每次只启动一个自有 FUSE 进程，挂载参数为 raw、4 MiB chunk、local worker、metadata backup 关闭；没有 drop caches。两个二进制只相差本步源码，基线为 `316026ece1ed2aebd2a9411e92d39e1a22b3322e2c947e9c772ffa07b667a203`，候选为 `0d027e245ce74472583335fb2a83d6a8f43f9751d05425f5f76a24c256a2981f`。

复测命令在每个挂载上执行同一目录的两次完整分页遍历，重复三轮，关闭逐项延迟采样并逐项校验 100,000 个名称：

```text
bin/benchmark-metadata -root <mount>/flat-100k -files 100000 -directories 1 -action readdir -concurrency 1 -operations 100000 -repeats 2 -latency=false
bin/benchmark-metadata -root <mount>/flat-100k -files 100000 -directories 1 -action readdir-stat -concurrency 1 -operations 100000 -repeats 2 -latency=false
```

| 操作 | 基线三轮 ops/s | 候选三轮 ops/s | 中位变化 |
| --- | ---: | ---: | ---: |
| `readdir` | 297,697 / 376,781 / 376,336 | 344,542 / 470,306 / 471,430 | 376,336 → 470,306（+24.96%） |
| `readdir-stat` | 264,886 / 267,826 / 278,696 | 307,581 / 306,724 / 305,366 | 267,826 → 306,724（+14.53%） |

所有遍历均返回完整且唯一的 100,000 项。根项目测试和 vendored `go-fuse/fs` 测试通过；完整 vendored 模块测试仍受其已有 `internal/barrier` 无函数体及 virtiofs 构建标签问题阻断，这与本补丁无关。普通 FUSE 测试、`go vet` 和 `git diff --check` 通过；本步没有改变一致性确认边界或启用长时属性租约。

另在同一主机的新工作区 `/data1/cpfs-registration-xfs-20261115` 做了同数据集的 XFS 资格运行。原生 XFS 的单轮 `readdir`/`readdir-stat` 分别为 4,774,397 / 681,588 项/s；候选 FUSE 同轮为 299,325 / 240,745 项/s。两者按脚本顺序分阶段运行，不能作为严格交错倍率，但说明本步主要消除了 go-fuse 重复登记的一部分成本，距离 XFS 仍有明显差距，整体目标没有完成。

这项结果只覆盖重复 READDIRPLUS identity registration。随机 stat、命名修改、远端多客户端和 XFS 对照仍需按各自工作负载单独测量，整体 XFS 目标继续进行。若未来上游版本改变 `inodeParents` 或 identity table 的并发契约，应重新验证后再替换快照；若真实回归出现重复项、NodeID/lookup 计数差异或父链丢失，立即回退这两个补丁。
