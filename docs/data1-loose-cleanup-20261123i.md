# `/data1` 顶层散落测试工件清理（2026-11-23）

本轮继续响应用户清理 `/data1` 的要求，处理上一轮目录归档后仍散落在挂载根目录的测试工件。当前 `cap1m` 正在 `/srv/compactfs-xfs/disk4` 运行；本轮只移动了 3.77 MB 小文件，没有启动或停止 benchmark、FUSE、RAID、QEMU 或其他重负载。

## 范围与安全门

候选必须同时满足：

- 位于 `/data1` 顶层；
- 普通文件，名称以 `compactfs-` 或 `cpfs-` 开头；
- 扩展名/后缀属于测试输出约定：`.json`、`.log`、`.txt`、`.mod`、`.sum`、`.patch`、`.pprof`、`.prof`、`current`、`-current-path.txt` 或 `.current`；
- 未被当前 Git 工作树中的文本引用；
- 未被任何进程以 `/data1/...` 路径打开；
- 不在受保护用户、AI/模型、FPGA、xfstests、活动 worktree 或已知多 Writer 证据目录中。

共得到 264 个文件、3,767,923 逻辑字节。没有把 `*.go`、`*.py`、`*.c` 或手册类文件纳入候选，也没有触碰剩余 54 个仍被引用或类型不匹配的 `compactfs-*`/`cpfs-*` 顶层文件。

## 归档与校验

归档根：

`/srv/compactfs-xfs/disk4/data1-loose-20261123i.GSB5IH`

流程：

1. 保存按字节排序的 `source-list.txt`；
2. 以 `cp -a` 复制每个源文件，保留 mode/mtime；
3. 逐文件比较源与目标的 size、mode、mtime 和 SHA-256；
4. 生成 264 行 `SHA256SUMS` 并在归档目录执行 `sha256sum -c`；
5. 仅在零差异后逐文件 unlink 源；
6. 删除后再次独立确认 264/264 归档 payload 存在、0 missing、0 源路径仍在。

本轮最终 reporting shell 表达式在删除完成后误对已删除源执行了一次 `xargs stat`，命令以 123 退出；这不影响先前已经完成的复制、全量校验和删除顺序。随后独立验证得到：

- `source-list.txt`：264 项；
- `SHA256SUMS`：264 项；
- 归档 payload：264 个；
- SHA 校验：264/264 `OK`；
- missing：0；
- source still present：0。

归档工件 SHA-256：

- `source-list.txt`：`50f80699143da9a3edc214b73bb4bc99e2f70d42b9b560cf055da720f3f7ad56`
- `SHA256SUMS`：`f88da0dccef543b5b83bfba86ae9f3827d4adde7a92331b77743b8b9191fa4cb`

归档 `du -sb` 为 3,804,719 B，分配空间为 4,513,792 B。

## `/data1` 结果

| 指标 | 清理前 | 清理后 | 变化 |
| --- | ---: | ---: | ---: |
| used bytes | 2,320,946,249,728 | 2,320,939,933,696 | -6,316,032 |
| available bytes | 1,517,934,145,536 | 1,517,940,461,568 | +6,316,032 |
| inode used | 1,562,341 | 1,562,077 | -264 |

`df` 的净释放高于 3,767,923 B 逻辑字节，反映 XFS metadata/目录项变化；不能把归档分配空间或逻辑字节当作下一轮可再次释放的空间。归档仍占用 disk4，属于可恢复移动而非物理擦除。

## 剩余空间结构

清理后 `/data1` 仍约有 2.2 TB used。主体是受保护数据：

- `datanext2-s3-2t-20261118`：约 1.1 TB 活动 S3/用户数据；
- `tiered-vgpu`：约 781 GB 用户模型/缓存；
- `codex-ai-suite-20261119`、`models`、`ai-bench`、`codex-ai-ckpt-20261119`：AI/模型数据；
- `fpga-*`：源码、bitstream/DCP、报告与生成工程；
- `cpfs-xfs`、`compactfs-xfstests-full-5yu7jf78`、`cpfs-multiwriter-Racp62` 和当前文档引用的多 Writer 证据。

因此当前规则下没有新的、可自动删除的大块 SAFE 数据。若需进一步获得数十 GB 空间，必须由用户明确扩大 FPGA、AI 或历史证据边界，再按整目录归档、硬链接组和 SHA 校验、`df` 增量结算逐批执行；本轮没有替用户做该决定。

## 验证记录

- 后置检查：`264/264` payload present，`0` missing，`0` source paths present；
- `sha256sum -c`：264 行全部 `OK`；
- `/data1` 普通文件清理后 inode 减少 264；
- 本轮没有运行 benchmark，也没有改变 CompactFS 源码、卷格式、Raft/Lease/Chunk 或性能结论。

精简机器可读结果见[summary JSON](data1-loose-cleanup-20261123i-summary.json)。
