# `/data1` 可恢复迁移 2026-11-24c

本记录对应用户再次要求清理 `/data1` 后执行的第三批固定根迁移。候选清单为
[`scripts/data1-cleanup-20261124c-roots.txt`](../scripts/data1-cleanup-20261124c-roots.txt)。
本操作是“复制、全量验证、独立 restore、逐根替换为兼容符号链接”，不是把内容
隐藏到 `df` 之外，也不是物理擦除。归档与独立恢复树均保留在 disk1。

## 候选与排除

本次处理 17 个已停止的 CompactFS/测试工件根：

```text
compactfs-history-noreplace-x55rn5f8
compactfs-meta-lock-audit-nmfqmf7o
cpfs-delayed-writer-yKFEdv
cpfs-mw-evidence-dca050b-6f82NH
cpfs-mw-evidence-bd7d4b6-Uh5vCi
cpfs-xfstests-current-20261116
cpfs-xfstests-current-20261116-r2
cpfs002
cpfs423
cpfsnative
spdk-go-opt-_4c4x7zb
compactfs-xfstests-full-audit-TEOWAvlp
cpfs-service-verified-hM5BX1FH
mdtest-native-smallfiles-20261104-1m
mdtest-native-smallfiles-4k-20261104-1m
upq-1ejuvucb
fcq-fajdnovu
```

初次清单还包含 `compactfs-xfstests-full-5yu7jf78`，但归档工具的可见进程门禁
在扫描阶段拒绝了它。复核确认 PID `3157507` 是 2026-11-12 启动后仍在运行的
`cpfs mount`，其 stdout/stderr 正指向该目录内的
`deployment-fixed-e872f6c014ef.log`。这个根不是停用草稿，已从清单移除并保持
原状；没有停止该服务，也没有截断其日志。

本轮未触碰活动 `datanext2-s3-2t-20261118`、`tiered-vgpu`、`jcache*`、
`media-gateway`、`cpfs-xfs`、`models`、FPGA/QZ 数据。`cpfs-xfs/spool` 在本次
操作前仍有当日修改，同样保持不动。

## 归档、验证与恢复演练

隔离根：

```text
/srv/compactfs-xfs/disk1/data1-cleanup-20261124c.Cc2DEsZS
```

数据所有者：

```text
archive/data   # /data1 兼容符号链接的目标
restore        # 独立、非 reflink 的恢复演练
```

固定根清单 SHA-256：

```text
716f70ccc9763f60175a61977b487c958b634bf3cd0ebe6ae2deefdf51465b46
```

manifest SHA-256：

```text
8d5211578894e2df30b0759afdad58683f8bc49c70d0428756e4d6b63d39ecb9
```

执行命令（均从仓库根目录）：

```bash
ionice -c2 -n7 nice -n10 python3 -B scripts/archive-data1-roots.py scan \
  --root-list scripts/data1-cleanup-20261124c-roots.txt \
  --out "$runroot/manifest.json"
ionice -c2 -n7 nice -n10 python3 -B scripts/archive-data1-roots.py copy \
  --root-list scripts/data1-cleanup-20261124c-roots.txt \
  --archive "$runroot/archive"
python3 -B scripts/archive-data1-roots.py verify \
  --root-list scripts/data1-cleanup-20261124c-roots.txt \
  --manifest "$runroot/manifest.json" --payload "$runroot/archive/data"
cp -a --reflink=never "$runroot/archive/data/." "$runroot/restore/"
python3 -B scripts/archive-data1-roots.py verify \
  --root-list scripts/data1-cleanup-20261124c-roots.txt \
  --manifest "$runroot/manifest.json" --payload "$runroot/restore"
roots_sha=$(sha256sum scripts/data1-cleanup-20261124c-roots.txt | cut -d' ' -f1)
python3 -B scripts/archive-data1-roots.py remove \
  --root-list scripts/data1-cleanup-20261124c-roots.txt \
  --manifest "$runroot/manifest.json" --expect-roots-sha256 "$roots_sha"
```

结果：

- scan：17 根、2,150 entries、1,215 files、931 dirs、4 symlinks、
  55,328,387 逻辑字节，0 hardlink group。
- copy：1,215 files、0 hardlink；工具在发布 archive 前对 payload 执行
  `sync -f`。
- archive verify：`{"ok":true,"entries":2150}`；逐文件 SHA-256、size、mode、
  UID/GID、mtime、xattr、symlink 和硬链接结构一致。
- restore verify：`{"ok":true,"entries":2150}`；使用独立、非 reflink 副本。
- remove：`{"removed_entries":2150,"roots":17}`；删除前重新核对清单 SHA、
  manifest、源 inode 身份、嵌套挂载和当前 PID namespace 的 cwd/fd 引用。

随后 17 个原路径逐个发布为指向 `archive/data/<root>` 的绝对符号链接，并逐个
确认链接目标仍可解析为目录。归档与 restore 现在是数据所有者，不应随意删除
其中一份；恢复时可先复制 archive 根到临时目录，用该 manifest 验证后再替换
符号链接。

## 空间结算

| 文件系统 | 操作前 used | 操作后 used | 操作前 avail | 操作后 avail |
|---|---:|---:|---:|---:|
| `/data1` | 2,175,740,792,832 B | 2,175,682,560,000 B | 1,663,139,602,432 B | 1,663,197,835,264 B |
| `disk1` | 1,134,203,662,336 B | 1,134,322,057,216 B | 2,704,676,737,024 B | 2,704,558,338,048 B |

`/data1` observed used 减少 **58,232,832 B**，available 增加
**58,232,832 B**。disk1 增加 118,394,880 B，对应 archive 与独立 restore
两份副本。该数字是 XFS 时点 `df` 差值，不代表物理 NAND 擦除量。

`/data1` 当前 `IUsed=104,506`；本轮没有在操作前保存独立的 inode 基线，
因此不声明精确的 inode 释放量。

## 仍受保护的内容

`/data1` 当前约 2.176 TB used 的主体仍是 `datanext2-s3-2t-20261118` 与
`tiered-vgpu`；其余大项是 models、media-gateway、FPGA/QZ、jcache 和被活动
`cpfs mount` 持有的 xfstests 根。要继续显著降低占用，必须由对应业务先停止
服务并决定迁移目标，再走同样的完整校验和恢复演练流程。
