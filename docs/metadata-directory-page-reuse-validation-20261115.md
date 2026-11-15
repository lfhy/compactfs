# FUSE 目录属性页复用验证（2026-11-15）

FUSE `directoryHandle` 原先每次 READDIRPLUS 页都创建新的 `[]meta.Entry` backing array。候选增加 `core.DirectoryPageReuseProvider` 和 `Namespace.ReadDirPageInto`，本地 FUSE 只把当前句柄上一页的有界属性 slice 以 `[:0]` 传回下一次读取。Namespace 仍在同一短 `mu.RLock` 下收集当前页，游标、取消、EOF、索引分歧、属性合并和持久化边界不变；Afero 与普通 `Access.ReadDirectory` 继续使用原 API。

返回页只在同一目录句柄下一次调用前有效。FUSE 在 `Readdirent` 中把当前条目复制到 `currentMeta`，把 wire `DirEntry` 和回复重放所需的名字复制到自己的结构后才取下一页，因此复用不会覆盖在途回复。切换 READDIR/READDIRPLUS、Seekdir、ReleaseDir 和错误路径都会丢弃或重置该 backing slice。

## 验证

新增 `TestDirectoryRAMPageIntoReusesBufferAcrossCursors`，覆盖跨页游标、同一 backing 地址和 EOF；`fs/meta`、`fs/core`、`export/fuse` 普通及 race 测试通过。

报告：[原始 3 轮 A/B JSON](/data1/cpfs-page-reuse-ab-r3-20261115/report.json)。同一 100,000 个空文件卷、fresh 挂载、base/candidate 交错、XFS 同轮对照，所有 compactfs 样本 `errors=0`，`queue_pending_jobs`、`raw_pending_jobs` 和 `queue_errors` 前后均为 0。

| 操作 | base 配对中位数 | candidate 配对中位数 | 配对变化 | XFS 中位数（约） |
| --- | ---: | ---: | ---: | ---: |
| `readdir` | 485,584/s | 566,349/s | **+16.63%** | 4,775,000/s |
| `readdir-stat` | 312,976/s | 346,924/s | **+10.85%** | 689,000/s |

候选二进制 SHA-256 为 `25c85c2b743fac770c898ac8807b2e6ff4191f8212c56ccf5af84de983eeae9d`，基线为 `845f0d5f231ba479b4ab23d612fca98d8268da7868b8f7737596f644ce1e8c1f`。收益主要来自句柄页分配复用，不代表元数据引擎或 XFS 已达 parity；本轮 candidate 仍约为 XFS 的 11.9%（`readdir`）和 50.3%（`readdir-stat`）。

为拆分前一轮属性缓存的影响，合入后又完成 6 轮严格增量 A/B：[主线复测 JSON](/data1/cpfs-page-reuse-main-ab-r6-20261115/report.json)。`16246b5`（属性指针缓存，SHA-256 `2f1c9b3cadb384d0aa6df5fb383d8573102482a739b3d94a3c87fa95e2e896ef`）对 `4f09c46`（页复用，SHA-256 `934f056422751403d8c0358052679ab9d9627b0ed6cc99fd5465d15daa6b8744`）的配对中位数为：`readdir` **+7.68%（6/6）**，`readdir-stat` **+4.67%（4/6）**。后者两轮候选较慢，故该收益按噪声中的中等改进记录，不能使用早期 3 轮结果替代 6 轮增量证据。
