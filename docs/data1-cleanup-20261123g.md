# `/data1` 第八轮可恢复归档清理（2026-11-23）

本轮按用户明确要求继续清理 `/data1`，边界是顶层 `compactfs-*` / `cpfs-*` 测试草稿：只选择未被 Git 跟踪文本引用、不是现有 worktree、且不属于 `cpfs-xfs`、`compactfs-xfstests-full-5yu7jf78`、`cpfs-multiwriter-Racp62` 的目录。归档完成后逐文件比较源与目标的大小、mode、mtime、symlink target 和 SHA-256，再删除源目录。未触碰 `datanext2`、`tiered-vgpu`、AI/模型、FPGA、media-gateway、活动 xfstests、`cpfs-xfs` 或任何受引用证据目录。

## 结果

- 213 个顶层测试草稿目录。
- 7,370,555 个非目录项（其中 3 个符号链接）、51,026 个实际目录。
- 源逻辑字节：6,082,472,030 B；源 `du` 去重分配约 5,246,332,928 B。
- 归档位于 `/srv/compactfs-xfs/disk4/data1-cleanup-20261123g-1795388767`，归档 `du` 为 7,060,733,952 B；可恢复，不是物理擦除。
- 验证问题：0。213/213 源目录现已 ABSENT；归档中 213/213 目录存在。
- `/data1` used：2,330,020,675,584 → 2,320,946,249,728 B，净释放 9,074,425,856 B。
- `/data1` available：1,508,859,719,680 → 1,517,934,145,536 B，增加 9,074,425,856 B。
- inode used：8,984,118 → 1,562,341，减少 7,421,777。
- 删除前后无测试进程引用这些路径，也未发现仍然存在的源目录。

`df` 净释放大于源 `du` 去重分配，符合大量小文件/inode 与 XFS metadata 的差异；不能把归档中 7,060,733,952 B 或源逻辑字节 6,082,472,030 B 混写成本轮 `df` 净释放。

## 证据 SHA-256

- 候选清单 `source-list.txt`：`6b3e0086226699c12b631f59c0df98ff48d47e8cf5714d99b8258adbc0dacb35`
- `inventory.json`：`2932d392b4afa084b47bde3d6d8d57b211a5e06218cb12036e38c07485e0f2ec`
- 归档内 `SHA256SUMS` 文件自身：`337067f7616b5bd9edda3040dddd30a165b6ee6ba860bc327730b3e00536e186`

复制阶段对每个普通文件同时计算源与目标 SHA-256，并对目录 mode、文件 size/mode/mtime 与 symlink target 比较；全部一致后才执行源目录删除。

## 保留边界

保留的受引用测试证据和用户数据包括但不限于：

- `/data1/datanext2-s3-2t-20261118`：活动 S3/用户数据。
- `/data1/tiered-vgpu`、`/data1/models`、`/data1/codex-ai-suite-20261119`、`/data1/codex-ai-ckpt-20261119`、`/data1/ai-bench`。
- `/data1/fpga-*` 的源码、bitstream、dcp、rpt 与生成工程。
- `/data1/cpfs-xfs`、`/data1/compactfs-xfstests-full-5yu7jf78`、`/data1/cpfs-multiwriter-Racp62`。
- Git 文档中仍直接引用的历史测试目录，以及注册 worktree。

本轮没有删除任何仍被文档引用的原始证据，也没有扩大 FPGA/AI/用户数据清理边界。
