# RENAME GETATTR 范围优化验证

状态：**采用**。共 180 个真实性能样本（108+24+24+24）；初轮 108 的 mixed 结果完整保留，唯一长窗口确认与两组预定 guard 均通过。运行时代码与冻结候选逐字一致，主线全量 Go 测试、vet、纯 Go 构建、完整 `export/fuse` 真实挂载普通/race 检查和三引擎共 24 项上游选例均通过。完整字段及原始证据绑定见[配套 JSON](metadata-rename-getattr-scope-validation-20261117.json)。

候选仅改 FUSE 属性回复的并发变更判定，并新增 go-fuse 不可变 protocol NodeID 读取接口。已知 concrete core、标准 bridge、同父目录、普通单链接源文件及目标不存在等条件满足时，仅父目录/源 NodeID 对应范围影响 GETATTR TTL；其他情况保留全局判定。外层 raw RENAME 到 bridge 的 MvChild/ExchangeChild 完成前仍持有全局变更区间。原有通知 fence、LOOKUP/READDIRPLUS 保守行为、core/meta 持久化与 fsync 边界保留。

正式测试 helper 保持 Go `os.Rename` 版本，source SHA `6d5b8eb3…`、ELF SHA `7759187f…`；先前去掉额外 Lstat 的 raw-helper 诊断未混入这里。base ELF 为 `4d4d39fe…`，candidate 为 `a0fc48f7…`。独立 CPU 0–3、Go 1.26.0、CGO=0、GOWORK=off、`-trimpath` 构建精确复现 candidate ELF，源码及模块输入构建前后未变；见[重构建记录](/data1/cpfs-rename-scope-artifact-verification-k41_totm/verification.json)。

性能负载与 daemon 固定 CPU 8–15、`GOMAXPROCS=8`，控制器 CPU 0；宿主为双路 Xeon Gold 6336Y，整机非独占。全部数据与底层原生 XFS 对照位于 `/data1` 的新建隔离目录。空文件使用 raw、4 MiB chunk、CPU local worker；关闭 writeback、metadata backup 和编码缓存，启用独占 kernel metadata cache。native 用于初轮、长窗口和单目录 guard，bbolt 单独验证默认引擎。没有 FPGA、数据压缩或块设备初始化。

资格检查只读 core Lookup，不能持有缓存 mutex 跨通知、存储调用或 I/O；固定 stripe 碰撞只降低租约，不保留 inode/FH 引用。条件依赖既有独占 writer 契约，以及 Linux 同目录 rename 对父目录和普通源 inode 的排他锁，hardlink 也要锁源 inode，见 [Linux 6.12 锁规则](https://www.kernel.org/doc/html/v6.12/filesystems/directory-locking.html)。未知 Access、跨父、flags、目录、多链接或不确定目标均 generic 回退；通知失败在 core 前返回。Node 成功返回时属性已发布，GETATTR 按 inode 读取最终值；LOOKUP/PLUS 的全局区间一直覆盖到 bridge 更新名字之后。没有新增存储选项、core/Afero/blk 设置、同步边界或跨导出缓存保证；默认 FUSE 和可选 cpfs transport 都保留。

初轮使用 20k 空文件、16 个目录、P1/P16、CREATE/UNLINK/RENAME、base/candidate/XFS 六种排列，共 108 样本。吞吐为原 helper 返回边界，包含名称构造、计时、延迟收集和 worker 启动；目录 fsync 另行计时。每格均先精确校验，后 fsync、完整命名空间校验；72 个 FUSE 样本各经历 seed/measure/verify 普通挂载，argv/config 一致且 PID 不同。XFS 仅 path/FD 重开，未卸载或全局丢缓存，不宣称冷缓存对等。

配对吞吐比取六个 block 内 candidate/base 比值的中位数；P95 比取双方六个 helper `p95_us` 中位数之比；CV 使用总体标准差，ddof=0。阈值在矩阵前冻结。聚合说明在矩阵开始后、首个 RENAME helper 前补充，未改原阈值；原说明将延迟字段写作 ns，实际按 helper 的 us 计算，比例不受单位转换影响。

| 初轮 cohort | 配对吞吐比 | 胜出 | P95 比 | 判定 |
|---|---:|---:|---:|---|
| CREATE / P1 | 0.993070 | 2/6 | 0.997448 | 通过原门槛 |
| CREATE / P16 | 0.957089 | 1/6 | 1.064183 | 失败：控制低于 0.97 |
| UNLINK / P1 | 0.988888 | 0/6 | 0.999191 | 通过原门槛 |
| UNLINK / P16 | 0.989105 | 3/6 | 0.967438 | 通过原门槛 |
| RENAME / P1 | 0.979966 | 1/6 | 1.021707 | 通过原门槛 |
| RENAME / P16 | 1.279198 | 6/6 | 0.872179 | 通过原门槛 |

RENAME/P16 配对提升 27.9198%，P95 比 0.872179；RENAME/P1 配对下降约 2.0034%，仍在预设 3% 范围内。CREATE/P16 配对 0.957089 是唯一失败控制，不能用双方吞吐中位数之比 0.970173 替代预定配对指标来判通过。初轮结论保持 mixed。

按原门禁仅允许的一次确认，在相同冻结 ELF/helper 下用 100k 文件、16 目录、P16、六轮 AB/BA 分别确认 CREATE 与 RENAME，共 24 样本：

| 唯一确认 | 配对吞吐比 | 胜出 | P95 比 | 判定 |
|---|---:|---:|---:|---|
| CREATE / P16 | 1.002766 | 3/6 | 0.983088 | 通过 |
| RENAME / P16 | 1.375313 | 6/6 | 0.741951 | 通过 |

确认没有替换初轮样本，先前 P1/UNLINK 控制仍保留。预定后续 guard 要求每个 cohort 的 P1/P16 配对吞吐比 ≥0.97 且 P95 比 ≤1.05；任何失败均拒绝本 ELF，不重复找正结果。已完成 native 单目录 24 样本：P1 配对 0.988559、P95 1.012230；P16 配对 0.988788、P95 1.011841，均通过。默认 bbolt、20k 文件、16 目录的最后 24 样本 guard 也通过，结果独立列于下表；这不替换 native 初轮与长窗口结果。

| 默认 bbolt guard | 配对吞吐比 | 胜出 | P95 比 | 判定 |
|---|---:|---:|---:|---|
| RENAME / P1 | 0.989877 | 0/6 | 1.006783 | 通过 |
| RENAME / P16 | 1.338734 | 6/6 | 0.859602 | 通过 |

独立复核初轮 865 个命令 exit=0、4104 次 fsync、432 份 manifest 记录、216 个 FUSE generation；唯一确认对应 253/912/96/72；native 单目录对应 265/192/96/72；默认 bbolt 对应 265/912/96/72。四组合计 1648 个命令、6120 次 fsync、720 个 manifest 记录、432 个 FUSE generation，覆盖 144 个普通 fresh-reopen FUSE 样本与 36 个 XFS path/FD-reopen 样本。所有 helper 错误数为 0，记录中的时间窗口检查、普通关闭和重开校验均通过，无残留挂载/daemon。manifest 的预期行数、阶段计数、路径存在与 seed-before/post-reopen 记录 digest 一致性独立核对通过；运行 guard 时没有再读取约 1.5 GiB 的初轮及确认 manifest 内容，因此不冒称已逐字独立重哈希，完整内容校验依据原 harness 记录。

初轮 P16 RENAME 相邻 before→after-return 计数窗口：GETATTR 中位数 99726.5→23284.5，约减少 76.65%；LOOKUP 40036→40038.5，基本不变。P1 RENAME GETATTR 19986→19986.5。它们与缩小属性回复抑制范围的预期机制吻合，但窗口包含 helper 边界外活动，且没有逐 NodeID trace，不能直接把每个请求归因到某条 API 或 GC。

真实 mounted 资格保留全部历史：首次 normal 21/21；首次 race 20/21，其中 native/precommit 未在 5 秒进入 engine admission，旧 helper 未记录终态 errno，原因仍未证明。仅替换诊断 waiter 的 select 后，native 20 次 race 和三引擎 21 格 normal/race 均通过，无 data race。原始失败日志、首版 SHA `1284e44a…`、当前 SHA `7c3b4ceb…` 和最小诊断 diff 均保留。此修改未改变 runtime、原有 5 秒诊断 wait、engine/outer 10 秒 gate、mutation retry 或 oracle。

这些 mounted 测试覆盖 concrete core/标准 bridge 的 late-wire 正反对照、三引擎 precommit 与通知 EIO 无副作用；实际 mounted Node→MvChild 窗口、unknown-wrapper/target fallback 的覆盖与对应 unit 证据需要区分，DAC/ACL stale-permission mounted 反对照尚未由这组日志证明。下述上游选例独立于此冻结资格矩阵。

主线使用 `CGO_ENABLED=0 GOWORK=off` 完成 `go test -count=1 ./...`、`go vet ./...`、`go build -trimpath -o bin/compactfs .`，均成功；CPU 0–3、`GOMAXPROCS=4`。同一工作树显式 `COMPACTFS_TEST_FUSE=1` 的完整 `export/fuse` 普通测试 3.322 秒、CGO=1 的 race 62.980 秒通过，未改旧 fixture 资格来冒充新路径。命令、日志 SHA、运行时/测试源码和单独主线构建 ELF 见[主线验证](/data1/cpfs-rename-getattr-scope-rx85ph7a/main-validation.json)；该主线 ELF 带自身 VCS 构建信息，不冒称它就是已测的 archive ELF。

另外在同一冻结实现上，原版 xfstests `generic/023 024 025 309 736 755 799 637` 分别使用 native、bbolt、Pebble，**每引擎 8 PASS，总计 24 PASS，0 FAIL/NOTRUN/HARNESS_ERROR**。具体 core 由 SDK Mount 组装，显式 `--exclusive-metadata-cache`；原 runner、独立私有 mount namespace、新隔离卷、CPU 8–15、`GOMAXPROCS=8`，无 scratch、allow-dev 或 shim。每项 attempt=1，helper/check 均退出 0，全部清理安全；`023/736` 按形状预计覆盖窄路径，没有逐请求命中 trace。native 启动前曾因新建根目录 0700 不可供数字 UID 搜索而被 runner 预检拒绝，尚未运行上游或创建卷；仅将本次根改为 0755 后首次实际执行通过，预检失败原样留证。详见[选例汇总](/data1/csx-h2184v17/final.md)及[JSON](/data1/csx-h2184v17/final.json)。这不是整个 xfstests suite 的认证。

这仍不是 XFS 等速结果：初轮候选 P16 RENAME 吞吐中位数仅为 XFS 的 5.6394%。XFS 的 P16 CREATE/UNLINK CV 分别 66.22%/83.19%，全部样本保留，不能据此推导稳定的 XFS 提升比例。长窗口、单目录 guard 与默认 bbolt guard 没有 XFS 样本，不能跨窗口/跨引擎拼接 XFS 比值；各 cohort 的结果也不合成为一个统一提升百分比。

独立审查阶段只在外部 `/data1` 复算和重构建；随后协调者应用相同运行时代码，并补充上述主线及上游验证。生产 `/cpfs` 未部署或重挂；本轮没有重新构建、加载或测试可选 cpfs 内核模块，其已有入口和标准 FUSE 能力均保留。
