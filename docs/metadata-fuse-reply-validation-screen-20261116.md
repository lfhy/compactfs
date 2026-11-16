# READDIRPLUS 回复级属性租约校验筛选（2026-11-16）

候选把 READDIRPLUS 回复中的逐项 `exclusiveMetadataCache.validReply` 合并为回复结束时的按 stamp 校验。每项的 `EntryOut` 指针只保留到当前固定 FUSE 输出缓冲结束；如果某个页面的 stamp 在回复期间失效，则把这条回复中对应的属性租约统一置零。这样只减少 mutex 检查，不延长任何可能与拓扑修改重叠的属性租约；普通共享挂载的 `metadataCache == nil` 路径不记录额外状态。

`export/fuse` focused 测试和 `CGO_ENABLED=1 GOWORK=off go test -race ./export/fuse -count=1` 通过。临时新增测试覆盖重叠修改清除整条回复租约，以及静止 stamp 保留一小时租约。候选源码随后撤回，没有改变生产实现。

原测量使用 `/data1/cpfs-known-parent-bench-20261115/baseline-volume`、100,000 个空文件、bbolt/raw/local、关闭 writeback/history/backup、`--kernel-metadata-cache=true`、默认 PLUS、256 项目录页；每个样本先完整预热，再等待 1.25 秒，测量两遍并校验完整目录、错误和 FUSE 计数。脚本没有保存队列排空断言，不能声称已核对队列。第一组分批运行的 6 对样本原始报告为 [`/data1/cpfs-reply-coalesce-ab-base/report.json`](/data1/cpfs-reply-coalesce-ab-base/report.json) 和 [`/data1/cpfs-reply-coalesce-ab-cand/report.json`](/data1/cpfs-reply-coalesce-ab-cand/report.json)，这组数据无效：初次基线构建在候选工作目录执行，基线与候选实际为同一 ELF（SHA-256 `0399a6452b59049ae7f84605153c268d362e81210e035697732f630e13ae0523`）；原先算出的 +3.74% 不是候选收益。保留原始文件，不据此筛选。

之后从正确工作目录重建基线（`/data1/cpfs-reply-coalesce-baseline/basebin`，SHA-256 `e5bf5d49f460c13fe031164e62aa0b98349396d0001ec4e25e7ccbad23499401`），与原候选交错运行各 6 轮，原始报告为 [`/data1/cpfs-reply-coalesce-ab-interleave-20261116/report.json`](/data1/cpfs-reply-coalesce-ab-interleave-20261116/report.json)：

| 操作 | 两构建的配对中位变化 | 正值轮数 | 证据边界 |
| --- | ---: | ---: | --- |
| `readdir` | +1.09% | 4/6 | 未执行候选热循环 |
| `readdir-stat` | +0.20% | 5/6 | 未执行候选热循环 |

每个计时样本完成两遍共 200,000 项、`errors=0`，但计时内 `READDIRPLUS`/`LOOKUP`/`GETATTR` 增量全部为零。候选修改的循环只在计时外预热时运行，因此这组热路径结果不能评价候选收益或拒绝候选，也不能推断首次填充的变化及噪声来源。原记录的归因撤销；候选未采用，生产源码和逐项租约校验保持原样。后续若筛选此候选，必须对 fresh 挂载的首次完整填充计时，并断言计时内出现 READDIRPLUS，另列内核热命中控制组。

后续已用冻结源码、统一构建和每格 fresh 首遍完成[独立重建对照](metadata-fuse-reply-validation-firstfill-20261116.md)：计时内实际执行 PLUS，配对中位 `readdir −0.24%`、`readdir-stat +0.34%`，均 3/6 胜，新候选不采用。该结果不修复或替代上述无效历史测量。
