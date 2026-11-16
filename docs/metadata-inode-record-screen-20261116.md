# Namespace 统一 inode 与锁布局筛选（2026-11-16）

本轮没有采用任何运行时候选。统一 inode V1/V2 虽将十万空文件 Namespace 的 retained 内存约降 24.7%，并行 `LookupAttr` 控制仍回退；加入 padding 的 V3 相对独立 padding 基线仍有读回退。单独 padding 也有 P1 混合结果。base-padded 的独立 FUSE/XFS 筛选另行记录，本文不覆盖该验证；统一 inode 未进入 FUSE。

[汇总 JSON](metadata-inode-record-screen-20261116.json)保存全部 14 格统计、关键配对/离散度、来源和文件 SHA；原始报告、脚本、二进制及源码留在下述 `/data1` 隔离目录。主仓库仅新增本轮文档，运行时、共同测试、默认选项、格式和确认边界均未变。统一 inode 没有进入真实 FUSE 测量。

## 来源与所有权

归档源码是 `c0af2fa91ce0c76782f8fafc3740fbf457bc10a1`。实验根为 `/data1/compactfs-inode-record-ptp5rjn6`，测量与独立分析根为 `/data1/compactfs-inode-record-validation-1794819125868198580`；前者 `README.master.md` 是交接入口。`base/` 为干净归档加共同回归，各树独立复制，未混入此前被否决的 native value-header、allocator、frame 合并或 scratch 候选。

| 树 | 相对来源的差异 | 状态 |
| --- | --- | --- |
| `base/` | 归档加共同测试 | 本轮原基线 |
| `candidate/`（V1） | 私有 `map[uint64]*inodeRecord`，目录 AVL 借同一权威 Entry；移除重复 `directoryAttrs` | 未采用 |
| `candidate-v2/` | V1 的 `lookupLocked` 锁内直接取 record；`..` 仅读 Parent | 未采用，copy/zero 假说未证实 |
| `base-padded/` | base 的 `mu` 后加一个 `cpu.CacheLinePad` | 独立布局控制，未采用 |
| `candidate-v3/` | V2 加同一 padding | 未采用 |

V1 将 Namespace 私有 live 状态与公开 `Snapshot` 分开。每个稳定 record 独占完整 Entry header，所有 dentry 只在 `mu` 保护下借其地址，属性页仍复制有界字段并清空 chunks/xattrs。准备阶段取得 Entry 值副本；浅 header 副本不授予 chunks/xattrs 的修改权，原有不可变 payload、准入后持锁更新和失败不发布规则保持。`publishEntryLocked` 在成功准入后持锁原址赋值，别名共同观察；最终删除、覆盖、restore 或 orphan reap 先移除相关目录/索引引用再释放 record，不能让 AVL 保留已退休 manifest。

公开 `Get`、完整 `Lookup`、Modify 输入及 `Snapshot()` 仍深拷贝 chunks/xattrs；属性查询仍不返回这些 payload。Open/Load 只消费 EngineStore 私有 image，成功 Load 一次交换 state/children/index/links 并推进原 epoch，失败/取消保留旧代。`timeOrders` 仍独立，没有新 option、schema、编码、持久化或 fsync 确认边界。这些都是外部原型设计，并非主线已统一 inode。

## 测量边界与顺序

共同 `probe.go` 的 V1/V2 各有 168 个 API 窗和 24 个独立 retained 诊断。V3 改用所有四树共同的 `probe-layout.go`，独立的一组包含 **448 个 API 窗、64 个 retained 进程**，没有拼入旧样本。

四组 A=base、B=V2、C=base-padded、D=V3。14 格各 8 个完整四方 block，Williams 四种顺序重复两次：每个变体在每个位置两次，任意两个变体的先后各四次。每个 invocation 是新进程/新 fixture；子进程固定 CPU 8–15、`GOMAXPROCS=8`，runner 在 CPU 0，`GOGC/GOMEMLIMIT/GODEBUG` 未显式设置。ELF 为 Linux/amd64、Go 1.26.0、CGO disabled；记录了子进程互不重叠，没有证明宿主 CPU 独占。

数据是同一个目录下 1,024/100,000 个空文件与固定字段，使用 `MemoryEngine`，不涉及 chunk/codec、FPGA、磁盘 backend 或网络。`lookup=LookupAttr`，`attr=GetChunk(inode,-1)`；同动作完整顺序预热在计时外，正式查询每窗 200 万次。Names/Full 每窗 10,000 次，只重复首个 256 项页；cycle 每窗 20,000 次 `Create+Unlink`，一 cycle 是两次 API。计时包括 goroutine 放行、索引、循环和逐次检查；完整 `Snapshot.Validate`、Entry/Dentry/时间、allocator/Orphans 校验在计时外。页速率不是整目录吞吐，cycle 速率不是单个调用速率。

四组共 515,200,000 个计时迭代、517,760,000 次 API、12,931,072 次查询预热。独立无符号 LCG/页/cycle 模型复算了所有 448 个 checksum；512 个进程均 exit 0、stderr 为空、verified 等于 files，完整字段校验合计 29,029,376 个种子文件。原 stdout 与合并行、命令参数、位置/顺序、实际布局和窗口均通过独立复核。

## 14 格四组结果

下面是各组吞吐中位数，查询单位 API/s，page/names 单位页/s，cycle 单位 cycle/s。百分比为“吞吐中位数之比”，大于 100% 较快；它不同于逐 block 配对比值的中位数。

| 动作 | 文件数 | P | A base | B V2 | C base-pad | D V3 | B/A | C/A | D/C |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| lookup | 1,024 | 1 | 7,806,869 | 8,167,191 | 7,814,073 | 8,237,603 | 104.62% | 100.09% | 105.42% |
| lookup | 1,024 | 16 | 7,460,124 | 6,869,679 | 10,807,834 | 10,189,251 | 92.09% | 144.87% | 94.28% |
| lookup | 100,000 | 1 | 2,942,009 | 2,888,788 | 2,679,557 | 3,268,780 | 98.19% | 91.08% | 121.99% |
| lookup | 100,000 | 16 | 7,501,722 | 6,696,913 | 10,137,592 | 10,242,443 | 89.27% | 135.14% | 101.03% |
| attr | 1,024 | 1 | 11,942,674 | 11,997,255 | 11,943,195 | 10,364,415 | 100.46% | 100.00% | 86.78% |
| attr | 1,024 | 16 | 10,291,586 | 10,010,265 | 10,571,226 | 10,694,100 | 97.27% | 102.72% | 101.16% |
| attr | 100,000 | 1 | 5,706,434 | 5,306,818 | 5,239,503 | 5,420,895 | 93.00% | 91.82% | 103.46% |
| attr | 100,000 | 16 | 10,091,155 | 10,186,827 | 10,511,702 | 10,399,316 | 100.95% | 104.17% | 98.93% |
| page | 100,000 | 1 | 62,435 | 63,336 | 60,610 | 65,152 | 101.44% | 97.08% | 107.49% |
| names | 100,000 | 1 | 161,664 | 176,697 | 158,821 | 174,854 | 109.30% | 98.24% | 110.09% |
| cycle | 1,024 | 1 | 125,921 | 129,721 | 125,434 | 129,935 | 103.02% | 99.61% | 103.59% |
| cycle | 1,024 | 16 | 110,195 | 113,284 | 111,421 | 114,253 | 102.80% | 101.11% | 102.54% |
| cycle | 100,000 | 1 | 103,280 | 111,825 | 95,483 | 111,859 | 108.27% | 92.45% | 117.15% |
| cycle | 100,000 | 16 | 87,616 | 94,099 | 86,073 | 97,253 | 107.40% | 98.24% | 112.99% |

关键控制的配对与波动如下；CV 为吞吐样本标准差/均值，按分子/分母列出，所有原样本均保留。

| 格子 | 对比 | 中位数之比 | 配对比中位数 | 胜数 | CV 分子/分母 |
| --- | --- | ---: | ---: | ---: | ---: |
| lookup/100,000/P1 | base_padded/base | 91.08% | 96.90% | 2/8 | 15.69%/19.23% |
| attr/100,000/P1 | base_padded/base | 91.82% | 87.58% | 2/8 | 13.36%/8.56% |
| cycle/100,000/P1 | base_padded/base | 92.45% | 98.69% | 3/8 | 17.97%/6.71% |
| lookup/1,024/P16 | base_padded/base | 144.87% | 144.97% | 8/8 | 3.12%/2.22% |
| lookup/100,000/P16 | base_padded/base | 135.14% | 133.11% | 8/8 | 10.82%/10.11% |
| attr/1,024/P1 | v3/base_padded | 86.78% | 86.90% | 2/8 | 15.78%/0.28% |
| lookup/1,024/P16 | v3/base_padded | 94.28% | 94.03% | 1/8 | 0.71%/3.12% |
| lookup/100,000/P1 | v3/base_padded | 121.99% | 102.79% | 5/8 | 19.53%/15.69% |

十万文件 P1 cycle 的 C/A 中位数之比为 92.45%，但配对中位数为 98.69%、3/8 胜，不能将前一个数字称为稳定的 7.55% 回退。该格 8 个配对比按 block 为 100.10%、64.26%、101.05%、89.68%、101.65%、99.89%、97.49%、65.40%。十万文件 P1 lookup 的 D/C 同样中位数之比 121.99%、配对中位数 102.79%，不能只报前者作稳定收益。JSON 保留全部 14 格五种对比、每个 paired ratio、统计量、关键原始索引/秒数/GC 计数及四方 interaction。

四方 interaction 采用每 block 的 `log(D/B)-log(C/A)`，先取对数差中位数再取指数，即 `exp(median(log(D/B)-log(C/A)))`，用于区分统一 inode 是否比原基线更受 padding 影响。它仍同时包含字段移动、对象大小和代码布局变化，不能隔离出一个 cacheline 的因果成本。

## retained 与 GC 的解释

64 个内存诊断是单独进程：完整验证返回后，持有 Namespace 时强制 GC 取 held；解除 Namespace 引用后再强制 GC 取 released，MemoryEngine 继续保活。retained 是两次 `HeapAlloc/HeapObjects` 之差；每个 released.NumGC 恰为 held.NumGC+1，共 128 次显式 GC。这不是精确 record 字节、进程 RSS、长期 churn 或旧公共 Snapshot 的无泄漏证明。

| 文件数 | 组 | held-minus-released 字节中位 | 对象中位 |
| --- | --- | ---: | ---: |
| 1,024 | base | 1,120,208 | 7,206.0 |
| 1,024 | v2 | 837,256 | 6,173.5 |
| 1,024 | base_padded | 1,120,688 | 7,206.0 |
| 1,024 | v3 | 837,368 | 6,174.5 |
| 100,000 | base | 102,288,184 | 701,050.0 |
| 100,000 | v2 | 77,028,616 | 600,788.5 |
| 100,000 | base_padded | 102,288,368 | 701,048.0 |
| 100,000 | v3 | 77,028,608 | 600,788.0 |

V1 十万文件 retained 字节中位为 102,287,640→77,028,272（约 −24.7%），V2/V3 也保留类似量级。**不能据此声称 GC CPU 减少 25%、暂停更短或文件系统吞吐更高。** 四组的全部 256 个 lookup/attr 计时窗 NumGC 增量为零，只表示没有额外完成的 GC 周期；并不证明 GC CPU 为零，也不能据此归因读回退。NumGC 和宽窗 MemStats 不测 GC CPU/暂停，分配增量还包含 probe/collector 开销。

## 真实布局诊断与因果限制

reflect 显示 `mutationMu=24`、`mu=48..71`、readerCount=64；amd64 pad 为 64B，插在 72..135，保持之前所有字段偏移不动。struct 大小不是 allocator/RSS 成本。正式每个进程在计时前诊断真实 Namespace，仅保留地址模而不记录指针：

| 组 | 进程 | struct B | base mod64/mod128 | counter 偏移 | Entries 偏移 | children 偏移 | counter/Entries 同 64B 行 | counter/children 同行 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| base | 128 | 2240 | 8 | 64 | 88 | 128 | 128/128 | 0/128 |
| v2 | 128 | 2208 | 8 | 64 | 88 | 104 | 128/128 | 128/128 |
| base_padded | 128 | 2304 | 8 | 64 | 152 | 192 | 0/128 | 0/128 |
| v3 | 128 | 2272 | 8 | 64 | 152 | 168 | 0/128 | 0/128 |

另有四组各 256 个最小 OpenNamespace 的独立地址模诊断，均为 `[8]`，与正式观察一致。两种 unpadded 布局都让 Entries header 与 readerCount 同行，只有 V2 额外让 children 同行；pad 将它们分开，但仍保留读者之间真正共享的 readerCount 原子写。布局敏感性有证据，不能称已测出 children false sharing 的单独因果成本或外推其他架构、分配形状。

## 正确性、失败记录与未覆盖范围

所有外部树的 `namespace_header_views_test.go` 字节相同，SHA 为 `78df61c00733419ab89ddddfedec95e138c94cd88542f8e6dfc76eb17e36cbf6`。通过三引擎的公共行为检查：旧 Snapshot/Get/Lookup/页不被后续属性、chunk、xattr、别名、rename、Load 改写；调用方修改返回 payload 不污染 live inode；门控成功/拒绝/取消时读者见完整旧态及正确最终别名属性。它不依赖 record 地址或布局断言。四处旧私有 fixture 仅适配 map 值类型，公共预期未变。

V1 meta、core/三导出普通及相关 race 全过；V2 完整普通 meta 全过；base-padded/V3 普通 meta 全过，V3 meta/core/三导出 race 全过，root 另完成 base-padded 同范围 race（09:37:40.638687 UTC 终端）。普通使用 CGO=0，race 使用 CGO=1，GOWORK=off。原始日志、exit code、时间、PID/PGID/affinity 和 SHA 见汇总引用。可选 seed 和 27 项真实内核挂载测试默认跳过；这不是全仓或 xfstests 验收，更不是原型的 FUSE/崩溃持久验证。

早期 V1 focused race 曾在明确性能窗口释放前误启动，已披露并保留 runner 原事件：08:57:04.599–08:57:13.014 UTC，外层 8.414632428s，不是 package 的 1.075s。它晚于独立 hot-stat runner 约 88.9s；没有静默删样/补样。后续测试与性能窗口均单独协调。本步文档复核没有重跑这些测试或任何基准。

## 决策与证据复核

V1 两格 P16 LookupAttr 均 0/6 胜，中位吞吐比 91.92%/88.39%；V2 独立矩阵仍 0/6 胜，90.61%/86.05%，不能将两次独立运行拼成 V1→V2 的严格提速对照。四组中 D/C hot attr P1 为 86.78%（2/8 胜），hot lookup P16 为 94.28%（1/8 胜），统一 inode V3 仍未过读控制。base-pad 虽在并行 lookup 控制胜出，P1/波动及真实导出门尚未解决，不能直接采用。主线仍保留原 snapshot/directoryAttrs、锁布局和公开 API。

原始证据位置与 SHA 全在本步 JSON 的 `artifacts`；关键入口：

| 本机入口 | 作用 | SHA-256 |
| --- | --- | --- |
| 实验根 `source.tar` | 完整归档源码 | `e01091f40a45b13855080cc14858d27b99960493beded6d6203f24914191906b` |
| 实验根 `README.master.md`、`v1/v2-frozen-source-manifest.json`、`v3-source-freeze.json` | 交接、各代源码和改动边界 | 完整 SHA 见 JSON |
| 验证根 `component-layout-report.json` | 四组原 stdout/命令/时间/校验数据 | `5bce43c7d1c831bf3a51ccdcbebb7082f2b31c74a4d0025c2293d37117ea0325` |
| 验证根 `component-layout-summary.json` | 独立统计、模型与来源复核 | `32e15262fadb5bbe23183adf44cc913d7e4e6f4d3a1e3b86263a67193a069d59` |
| 验证根 `README.layout-results.md` | 独立分析范围与全部关键配对 | `0f26ce05bce52b190650bfd2c5bc9592cf3e6147e1a023821321cb9d18b8b115` |
| 验证根 `probe-layout.go` / `component-layout-runner.py` | 共同模型与 Williams 编排 | `694d8e0642bdd19423f3d15b77e6fdcbe6da14b8e46cbfc9470ed9e49225e05c` / `be287158dec952a7ae1fbdf82bfaf541c51819c7ca9b599d5a1f3b9968b3ff39` |
| 验证根 `analyze-layout-independent.py` | 独立离线模型/配对/布局复算 | `0109a0f95c16b1e64dfd0f03c2722c7bc994d7345e0d52905a17299356538eb8` |

V1/V2 的 raw/summary、共同 probe 和各 ELF，V3 的四 ELF/buildinfo、`layout-builds.json`，全部 runtime/fixture patch、共同 test patch 及测试日志另有单独 SHA。report 的 `source_revision` 仅标识基线，`source_sha256` 仅绑定 probe；不能把它当整个候选运行时源码 hash。archive、各代 patch/manifest、ELF 和独立复核共同绑定实验。`layout-builds.json` 记录 V2/base-pad/V3 的构建命令，原 base 命令没有补写成已记录；四组 buildinfo/ELF hash 保留。

本机只读复核例子（只核对已有文件，不运行负载）：

```sh
python3 - <<'PYVERIFY'
import hashlib, json
from pathlib import Path
summary = json.loads(Path("docs/metadata-inode-record-screen-20261116.json").read_text())
for entry in summary["artifacts"]:
    path = Path(entry["path"])
    assert hashlib.sha256(path.read_bytes()).hexdigest() == entry["sha256"], path
assert len(summary["four_source_component"]["cells"]) == 14
assert summary["four_source_component"]["verification"]["all_512_exit0_empty_stderr"]
print("artifact hashes and 14-cell evidence verified")
PYVERIFY
```

需要重建或复测时使用独立新输出目录，并按原 runner 的 CPU/预热/顺序与确认边界重新记录；不可覆盖本轮 raw/summary。完整候选 patch 不含共同测试（因为所有对照树已有），从干净归档重建还需 `shared-tests.patch`。`base-padded` 的独立 FUSE/XFS 筛选及正常重挂字段验证另行记录，本文不覆盖该验证；统一 inode 未进入 FUSE、未获运行时采用，不能用本轮 RAM 数字推算整体 XFS 达标。
