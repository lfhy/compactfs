# UNLINK 最终 inode 发布优化

`fs/meta/links.go` 现在对最终、无保留的普通文件 UNLINK，省去两次不可观察的中间 inode 属性发布和一次随即删除的时间顺序更新。它仍在原有修改锁下执行原事务准入，再在同一独占 RAM 锁内更新父目录时间、删除名字索引与 inode、追加变更事件。读者只能看到完整旧态或完整删除后的状态；返回给 core 的 removed Entry 保留最终 ctime、数据引用和 xattr 的独立副本。

打开句柄/metadata owner 的保留判断没有变化，retained、多链接、目录和其他特殊节点继续走原发布流程。`removeDentryIndexLocked` 只负责名字哈希、链接集合和 AVL，调用方必须在释放 mu 前发布完整 inode 或删除它。异步回调不捕获该索引或可变 Entry，仍拥有预编码值；接收、后台提交和 fsync 的确认边界保持。

这是共享 Namespace 优化，FUSE 与 Afero 原路径均可达；blk 没有路径 UNLINK，但继续使用相同核心。没有新增 CLI/TOML 选项、默认值或磁盘格式，也没有修改标准 FUSE 与可选 cpfs 传输。

## 组件与真实挂载

最初组件筛选使用 20,000 空文件、MemoryEngine、固定 20,000 次操作，CPU 0–3、`GOMAXPROCS=4`，六轮 AB/BA；准备与完整 Snapshot 校验不计时。最终文件中位耗时 `3945 → 3665 ns/op`，中位数之比折算吞吐 +7.64%，6/6 胜，分配仍为 30 alloc / 2008 B。retained、多链接与目录控制接近持平。它不是磁盘或 FUSE 吞吐。

真实挂载用基线 `324514c`（含 bbolt 取消结果修复）和仅增加本优化的候选，在 `/data1` XFS 的新建隔离目录上交错运行六轮 AB/BA。每格共 100,000 个空文件、16 个目录，P1 顺序处理，P16 各自处理一个目录；共 24 个样本。Go 1.26.0、纯 Go、标准 `/dev/fuse`、native 元数据、raw codec、4 MiB chunk，关闭 writeback、metadata backup 和编码缓存，开启独占 kernel metadata cache。daemon/helper 固定 CPU 8–15、`GOMAXPROCS=8`，控制器 CPU 0；整机并非独占。

seed 普通关闭后按同配置重挂并完整预遍历。API 计时包含路径格式化、时钟、延迟收集和 worker 启动，不含准备、后续目录 fsync 或重开校验。每个样本单独 fsync 各目录，再普通关闭/fresh 重挂，完整核对名字、inode/别名、mode、size、Nlink、UID/GID、rdev 和三个时间；24 个样本全部通过，无丢弃失败样本。

| worker | 基线 ops/s | 候选 ops/s | 中位数之比 | 配对中位变化 / 胜轮 | P95，µs |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 36,678 | 37,060 | +1.04% | +0.73% / 6/6 | 30.661 → 30.250 |
| 16 | 49,554 | 53,374 | +7.71% | +6.62% / 6/6 | 1,247.406 → 1,170.324 |

基线/候选总体 CV（`ddof=0`）分别为 P1 `0.47%/0.64%`、P16 `1.79%/3.18%`。收益仅支持本机此数据集与 native/标准 FUSE；这批没有 XFS 参照，不能与其他轮次拼接成 XFS 加速比，也不能外推到含数据、压缩、远端、冷缓存或逐次 fsync 的负载。另一组[并发准入候选](metadata-topology-admission-screen-20261117.md)已因长窗口无收益及尾延迟回退被拒绝，本优化不包含它。

默认 bbolt 另做同方法的 20,000 文件、16 目录、六轮 AB/BA，共 24 个新样本，均通过完整校验和普通重开：

| worker | 基线 ops/s | 候选 ops/s | 中位数之比 | 配对中位变化 / 胜轮 | P95，µs |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 37,702 | 38,773 | +2.84% | +2.55% / 5/6 | 28.784 → 28.229 |
| 16 | 52,435 | 55,695 | +6.22% | +6.37% / 6/6 | 1,186.297 → 1,176.663 |

两边总体 CV 为 P1 `2.57%/0.36%`、P16 `3.30%/2.79%`。原 harness 改用 bbolt 时，首个 seed 的检查仍写死 native，在计时前被工具拒绝；原失败 report 与零残留清理记录保留。修正该断言后先跑 64 文件 smoke，再在全新目录执行上述完整 24 样本，未覆盖或补写失败样本。

## 验证与来源

外部候选的 meta/core 普通与完整 race 测试通过，既有回归覆盖三引擎、类型门禁、别名/retained、时间、change journal、事务拒绝和普通重开。初次完整 race 发现 bbolt 的同步 Update 可提前返回取消而 writer 随后提交，原失败日志保留；独立提交 `324514c` 修复并由旧实现确定失败的新回归验证，移植修复后完整 meta/core 普通与 race 均通过，未把原失败当作随机噪声。

主线全量 `go test -p=1 ./...`、`go vet ./...`、纯 Go build、`COMPACTFS_TEST_FUSE=1` 的 FUSE 普通测试及 meta/core/FUSE 完整 race 均通过。第一次并行全量测试有一条 `TestMetaRaftFullBackupRestoreGenesisAndFreshReplica` 失败：第二次覆盖写时不足三个健康 Data 节点，日志含注册 timeout。该用例采用 30 ms 注册/RPC 预算与 500 ms 租约，Meta healthz 不承诺实时 RF3 可写；没有当时各节点 Expires 的完整 trace，不能声称已证明具体根因。保留原失败；源码不变的串行专项 10/10 和后续串行全量通过。本提交不混入注册重试或健康合同修改。

可复用的 `BenchmarkNamespaceUnlinkRAM` 保留最终文件、retained、多链接、目录四形状与计时外 Snapshot 校验。固定规模运行示例：

```bash
taskset -c 0-3 env CGO_ENABLED=0 GOWORK=off GOMAXPROCS=4 \
  go test ./fs/meta -run '^$' -bench '^BenchmarkNamespaceUnlinkRAM$' -benchtime=20000x -count=1
```

原始测量 report 的 `provenance.build_record=null` 保持不动；独立补证从干净 `324514c` 和候选源码重建，分别逐字复现两份实测 ELF，非测试构建源码仅 `links.go` 不同。第一次 worktree 重建因缺少 VCS stamp 导致 SHA 不同的记录也保留，随后使用实际 `.git` 目录的同提交本地 clone 成功复现。

完整原始 report、逐轮比值、ELF/源码补丁/runner/helper 的 SHA、补充构建绑定及先前失败来源见[结构化记录](metadata-unlink-publication-validation-20261117.json)。原始性能材料位于 `/data1/cpfs-rename-unlink-20261117-tu7pn4ma/unlink-publication-confirm`。本轮没有部署到 `/usr/bin`、重挂用户 `/cpfs`，也没有运行完整 xfstests。
