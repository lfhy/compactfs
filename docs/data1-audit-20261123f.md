# `/data1` 第七轮只读清理审计（2026-11-23）

本轮只做审计，没有删除、移动、`git worktree prune` 或修改仓库数据。审计时 `cap1m` 正在同一主机的 `/srv/compactfs-xfs/disk4` 运行，所有命令均限制为低负载只读检查。原始证据：

- `/srv/compactfs-xfs/disk4/cpfs-data1-audit-round7-1795386673/report.md`
- `/srv/compactfs-xfs/disk4/cpfs-data1-audit-round7-1795386673/inventory.tsv`
- `/srv/compactfs-xfs/disk4/cpfs-data1-audit-round7-1795386673/candidates.json`
- `/srv/compactfs-xfs/disk4/cpfs-data1-audit-round7-1795386673/SHA256SUMS`

`report.md` 的 SHA-256 为 `b77fbd60101f486cc38346d9b034da5df7e055110d56e415ef191d94cd0d3e50`；32 个证据文件经 `sha256sum -c` 全部通过。

## 结论

- 按当前“只清理明确 SAFE 叶”的规则，**可自动 SAFE 的叶为 0 个、0 B**。
- 上轮遗留复核集合为 **28,702,760,960 B（28.703 GB）**：60 个 FPGA `*.gen`/`*.runs` 叶、FIO 证据和 `cpfs-multiwriter-Racp62`。它们都不是自动 SAFE。
- `/data1` 现有 9 个 Git worktree，合计 **530,075,648 B**，无 open ref；3 个 dirty、6 个 clean。mtime 均不够老，两个 clean worktree 仍被文档引用，本轮不建议删除。
- `git worktree prune --dry-run -v` 命中 **139 个缺失注册**，对应 admin 元数据 **18,878,464 B**，位于 `/dev/sda3`，**不会回收 `/data1` 空间**。全部 302 个 admin 目录共 47,722,496 B，不能把这个数字当作 prune 收益。
- `/data1/.gen`、`/data1/.runs` 不存在；此前所称的 12.44 GB 和 13.71 GB 实际是 FPGA 工程内部的 60 个 `*.gen`、`*.runs` 目录。

## 容量基线

实际挂载为 `/dev/nvme3n1`、XFS、无子挂载。审计时：

- `df used`：**2.330 TB**
- `df avail`：**1.509 TB**
- inode used：**8,984,118**
- `du -x` 顶层 allocated：**2.266 TB**

两者相差约 **63.99 GB**，不能全部归因到某个目录，也不能承诺等量回收。

## 前十大实际占用

| 排名 | 路径 | allocated |
|---:|---|---:|
| 1 | `/data1/datanext2-s3-2t-20261118` | 1,202.595 GB |
| 2 | `/data1/tiered-vgpu` | 837.832 GB |
| 3 | `/data1/codex-ai-suite-20261119` | 69.410 GB |
| 4 | `/data1/models` | 46.312 GB |
| 5 | `/data1/ai-bench` | 20.000 GB |
| 6 | `/data1/fpga-multialgo-20261101-155656` | 19.452 GB |
| 7 | `/data1/codex-ai-ckpt-20261119` | 19.014 GB |
| 8 | `/data1/fpga-gzip-eightgb-20261101-ll4j3905` | 8.565 GB |
| 9 | `/data1/fpga-algorithm-opt-20261101-xnr5z9nf` | 7.149 GB |
| 10 | `/data1/fpga-minlz-20261101-ivc6h9nl` | 3.888 GB |

前 10 项占 **98.6%**。`datanext2` 的 1.2026 TB 几乎全在 `archive/`，是活动 S3/用户数据；`tiered-vgpu` 主要包含 checkpoint-cache 308.1 GB、deepseek-gsq-stage 182.7 GB、h3-full-cache 144.1 GB、media-image-checkpoints 134.8 GB 等，全部按用户数据保护。

## 风险边界

- `codex-ai-suite`、`codex-ai-ckpt`、`ai-bench`、`models` 全部标为 **AI-DATA-DO-NOT-TOUCH**。suite 内部有两个约 19 GB 的 checkpoint 副本，但 inode 不同、没有执行 38 GB 内容哈希，不能宣称重复，也不能删除。
- 60 个 FPGA 生成叶去重后 **25,710,243,840 B**，包含 845 个 `.dcp`、4 个 `.bit`、469 个 `.rpt`；其中 qz01 两棵树共享 492 个硬链接 inode，必须成组处理。
- FIO 目录 **1,862,914,048 B** 被 `docs/benchmark.md` 引用为失败算法证据。
- `cpfs-multiwriter-Racp62` **1,129,603,072 B** 被多份 multiwriter 文档直接引用，含运行态、数据库及生成凭据；审计没有读取或输出凭据内容。
- 证据归档中没有发现上述 FPGA/FIO/Racp 对象的现成同名归档副本。

若用户明确扩大 FPGA/证据边界，报告中的“最大可回收前 10”合计 **12,287,389,696 B（12.287 GB）**，但当前均不属于自动 SAFE。

## 建议的精确下一步

**Batch 0：仅处理 139 个缺失 worktree 注册。**

1. 在 `/root/compactfs` 重新执行并保存 `git worktree prune --dry-run -v`，确认仍为 139 行。
2. 保存 `git worktree list --porcelain`，归档对应的 139 个 `.git/worktrees/<id>`。
3. 确认无 `index.lock` 后，经明确批准再执行 `git worktree prune`。
4. 预计回收根盘约 **18,878,464 B**，`/data1` 回收 **0 B**。

本轮不建议删除任何 `/data1` 数据或现有 worktree。若之后扩大边界，建议依次处理 FIO 整目录归档、qz01 成对 `.gen`/`.runs`、Racp62 整目录，再考虑单组 FPGA 生成叶；每批必须先归档、校验 SHA 和硬链接组，再按实际 `df` 增量确认收益。

## 与 Multi-Writer 工作的关系

该审计不改变 CompactFS 代码、卷格式、Raft/Lease/Chunk 语义或任何验收结论。`cap1m`、RAID/EC 和后续性能测试仍使用 `/srv/compactfs-xfs/disk4` 的隔离目录；`/data1` 的活动 `datanext2`、`tiered-vgpu`、AI 数据、FPGA 构建、xfstests 和 `/data1/cpfs-xfs` 均未触碰。

