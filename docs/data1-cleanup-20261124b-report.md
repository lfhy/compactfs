# `/data1` 可恢复迁移 2026-11-24b

本记录对应固定根清单
[`scripts/data1-cleanup-20261124b-roots.txt`](../scripts/data1-cleanup-20261124b-roots.txt)。
操作于 2026-11-24 约 01:43–01:53 CST 执行。用户明确要求继续清理 `/data1`
并允许使用其他磁盘；本操作是“复制、全量验证、独立 restore、逐根替换为兼容
符号链接”，不是把内容仅从 `df` 计数中隐藏，也不是物理擦除。

## 候选与边界

本次只处理以下四个完整根：

- `codex-ai-suite-20261119`
- `ai-bench`
- `codex-ai-ckpt-20261119`
- `Vitis_Libraries-2021.1`

执行前通过现有 no-atime 尺寸图核对候选，未触碰活动
`datanext2-s3-2t-20261118`、`tiered-vgpu`、`jcache*`、`media-gateway`、
`compactfs-xfstests-full-5yu7jf78`、`cpfs-xfs`、`models` 或 `fpga-gzip-eightgb`。
四根共有 2,066 个普通文件、146 个目录、1 个内部 symlink，manifest 记录
108,715,593,111 逻辑字节和 2,213 条 entries；无硬链接组。

执行前 mountinfo 检查确认四根不是挂载点且不含可见嵌套挂载。
`/proc` 可见 cwd/fd 扫描检查了 6,877 条路径，未发现候选引用。该检查不能 fence
其他 PID namespace、内核内部持有或扫描后新进入的进程；manifest 复核后、首个
unlink 前再次执行同样检查，并要求 source quiescence。

唯一 symlink 是 `Vitis_Libraries-2021.1/comp -> data_compression`，为根内相对
目标，归档和 restore 均原样保留。候选内没有候选集合外硬链接。

## 归档、验证与恢复演练

隔离根：

```text
/srv/compactfs-xfs/disk1/data1-cleanup-20261124b.ljZNFg96
```

其中的数据所有者：

```text
archive/data   # 发布到 /data1 符号链接的目标
restore        # 独立、非 reflink 的 restore drill
```

固定根清单 SHA-256：

```text
4601fad91d6793d80374146541d40bb1f9803437ba4385880eebe44feb415be1
```

manifest SHA-256：

```text
2f9e9e13d2a78a535ce470209967c2c87bf23f5647bccde958e8b31c9a671dad
```

执行命令（均从仓库根目录）：

```bash
ionice -c2 -n7 nice -n10 python3 -B scripts/archive-data1-roots.py scan \
  --root-list scripts/data1-cleanup-20261124b-roots.txt \
  --out "$runroot/manifest.json"
ionice -c2 -n7 nice -n10 python3 -B scripts/archive-data1-roots.py copy \
  --root-list scripts/data1-cleanup-20261124b-roots.txt \
  --archive "$runroot/archive"
ionice -c2 -n7 nice -n10 python3 -B scripts/archive-data1-roots.py verify \
  --root-list scripts/data1-cleanup-20261124b-roots.txt \
  --manifest "$runroot/manifest.json" --payload "$runroot/archive/data"
cp -a --reflink=never "$runroot/archive/data/." "$runroot/restore/"
ionice -c2 -n7 nice -n10 python3 -B scripts/archive-data1-roots.py verify \
  --root-list scripts/data1-cleanup-20261124b-roots.txt \
  --manifest "$runroot/manifest.json" --payload "$runroot/restore"
```

结果：

- scan：2,213 entries，2,066 files，146 dirs，1 link，0 hardlink groups，
  108,715,593,111 逻辑字节，158.737 s。
- copy：2,066 files、0 hardlinks，95.522 s；工具复制后对 payload 执行
  `sync -f`。
- archive verify：`{"ok":true,"entries":2213}`，逐文件 SHA-256、size、
  mode、UID/GID、mtime、xattr、symlink 和硬链接结构一致。
- restore drill：`cp -a --reflink=never` 创建独立的 102 GiB 逻辑树；再次
  verify 为 `{"ok":true,"entries":2213}`。

源删除使用同一 manifest、同一固定根清单 SHA，并在 manifest 扫描后及首个
unlink 前重新检查挂载与可见进程引用。结果为：

```json
{"removed_entries":2213,"roots":4}
```

随后四根原路径被原子发布为指向 `archive/data/<root>` 的 symlink。归档和
restore 是当前数据所有者，不应把其中一个当作可随手清理的临时副本。恢复时
可先将对应 archive 根复制到临时目录，用该 manifest 验证，再替换 symlink。

## 空间结算

| 文件系统 | 操作前 used | 操作后 used | 操作前 avail | 操作后 avail |
|---|---:|---:|---:|---:|
| `/data1` | 2,280,463,855,616 B | 2,175,740,792,832 B | 1,558,416,539,648 B | 1,663,139,602,432 B |
| `disk1` | 916,758,974,464 B | 1,134,203,658,240 B | 2,922,121,424,896 B | 2,704,676,737,024 B |

`/data1` 实际 observed used 减少 **104,723,062,784 B**（约 97.53 GiB），
`df` available 增量与之一致。disk1 增加约 217.4 GB，对应 archive 与独立
restore 两份数据。该减少是 XFS 删除后的 observed 差值，不是对物理 NAND
擦除量的声明。

## 仍受保护的内容

本次没有处理占用 `/data1` 绝大部分的活动/模型/FPGA/xfstests 数据。后续若要
继续扩大回收，必须逐个确认所有者、活动和 restore 边界；不得把本记录当作对
这些路径的删除授权。
