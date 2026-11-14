# FUSE 目录页大小与 pprof 诊断（2026-11-15）

本轮把 compactfs 元数据页从默认 256 项提高到允许上限 4096 项，检查是否能减少首次大目录填充的工作。FUSE wire 请求的数量和大小没有变化，运行时没有采用这个参数作为新默认值。

| 样本 | helper 秒 | daemon 回调区间总和 | write 包装区间总和 | PLUS 请求 | 请求大小 |
| --- | ---: | ---: | ---: | ---: | --- |
| 默认页 256 | 0.514789298 | 231770834 ns | 9654703 ns | 4168 | 4096 B |
| 页 4096 | 0.533830613 | 246981475 ns | 10056677 ns | 4168 | 4096 B |

页 4096 的单个资格样本约慢 3.70%；这两格不是交错正式 AB，因此只用于排除路线。更大的用户态页不能合并内核已经发出的 4168 次请求，同时增加了每个目录句柄保留的工作集。

独立的 5 秒 pprof 在 8 次遍历期间采到 310ms 样本：`rawFileSystem.readDirectory` 累计约 70.97%，go-fuse `rawBridge.Lookup` 约 64.52%，`addNewChild/addNewNode` 约 41.94%，`core.Lookup` 约 22.58%，`Namespace.lookupLocked` 约 19.35%；运行时分配、GC 和身份表 map 也可见。这是采样堆栈的诊断归因，不是精确 CPU 分区。

完整字段、fresh 重挂和普通关闭由资格 runner 校验；产品源码、生产挂载和 `/usr/bin/compactfs` 未修改。原始结果、pprof、运行器和 SHA-256 见 [摘要 JSON](metadata-readdir-page-size-diagnostic-20261115.json)。整体 XFS 目标仍未完成。
