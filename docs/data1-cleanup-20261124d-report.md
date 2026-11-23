# `/data1` 第四批可恢复清理：停用 xfstests 草稿（2026-11-24d）

用户再次明确指出 `/data1` 需要清理。只读审计确认没有其他可立即回收的
`>100 MiB` 非活动根；唯一可回收的大型旧测试草稿是
`compactfs-xfstests-full-5yu7jf78`，但其日志由 PID `3157507` 的 `/cpfs`
挂载服务持有。复核显示：

- `/cpfs` 没有任何打开文件用户；
- 服务日志最后修改时间为 2026-11-12，大小仅 84 B；
- 对应 metadata 自 2026-11-12 启动后未再更新；
- 该根 1.51 GB，主要由 59,774 个文件的 xfstests 结果组成。

因此先正常卸载 `/cpfs`，服务自行退出，再按可恢复归档流程迁移该固定根。
`cpfs-xfs` 卷、配置和用户数据没有删除；需要时可从
`/etc/compactfs/cpfs.toml` 重新启动该导出。

## 归档与验证

固定根清单：
[`scripts/data1-cleanup-20261124d-roots.txt`](../scripts/data1-cleanup-20261124d-roots.txt)

```text
compactfs-xfstests-full-5yu7jf78
```

隔离运行根：

```text
/srv/compactfs-xfs/disk4/data1-xfstests-cleanup-20261124d.XFsI3xyG
```

数据所有者：

```text
archive/data   # /data1 兼容符号链接目标
restore        # 独立、非 reflink 的恢复演练副本
```

固定清单 SHA-256：

```text
7023fec64e34184a12d77c81e68327c008ef7ad7fc6d9379fea1997a2588bfdb  scripts/data1-cleanup-20261124d-roots.txt
```

manifest SHA-256：

```text
0d54fc267b3d001d7f94c791e5b59e4386a38d801b03e4fcde9cc8a05a69be84  manifest.json
```

执行命令均从仓库根目录运行：

```bash
ionice -c2 -n7 nice -n10 python3 -B scripts/archive-data1-roots.py scan \
  --root-list scripts/data1-cleanup-20261124d-roots.txt \
  --out "$runroot/manifest.json"
ionice -c2 -n7 nice -n10 python3 -B scripts/archive-data1-roots.py copy \
  --root-list scripts/data1-cleanup-20261124d-roots.txt \
  --archive "$runroot/archive"
python3 -B scripts/archive-data1-roots.py verify \
  --root-list scripts/data1-cleanup-20261124d-roots.txt \
  --manifest "$runroot/manifest.json" \
  --payload "$runroot/archive/data"
cp -a --reflink=never "$runroot/archive/data/." "$runroot/restore/"
python3 -B scripts/archive-data1-roots.py verify \
  --root-list scripts/data1-cleanup-20261124d-roots.txt \
  --manifest "$runroot/manifest.json" \
  --payload "$runroot/restore"
roots_sha=$(sha256sum scripts/data1-cleanup-20261124d-roots.txt | cut -d' ' -f1)
python3 -B scripts/archive-data1-roots.py remove \
  --root-list scripts/data1-cleanup-20261124d-roots.txt \
  --manifest "$runroot/manifest.json" \
  --expect-roots-sha256 "$roots_sha"
```

结果：

- scan：1 根、16,792 目录、59,774 文件、2 符号链接、76,568 entries、
  0 hardlink group、1,348,085,319 逻辑字节、7.521 s；
- copy：59,774 文件、0 hardlink、9.956 s；发布前已对 payload 执行
  `sync -f`；
- archive verify：`{"ok":true,"entries":76568}`；
- restore verify：`{"ok":true,"entries":76568}`；restore 使用
  `--reflink=never` 的独立副本；
- remove：`{"removed_entries":76568,"roots":1}`；删除前重新校验清单 SHA、
  manifest、源 inode 身份、嵌套挂载和可见进程引用。

随后原路径发布为指向 archive 的绝对符号链接：

```text
/data1/compactfs-xfstests-full-5yu7jf78
  -> /srv/compactfs-xfs/disk4/data1-xfstests-cleanup-20261124d.XFsI3xyG/archive/data/compactfs-xfstests-full-5yu7jf78
```

## 空间结算

| 项目 | 操作前 | 操作后 | 变化 |
|---|---:|---:|---:|
| `/data1` used | 2,175,682,560,000 B | 2,174,302,281,728 B | -1,380,278,272 B |
| `/data1` available | 1,663,197,835,264 B | 1,664,578,113,536 B | +1,380,278,272 B |
| `/data1` inode used | 104,506 | 27,939 | -76,567 |
| disk4 archive allocated | 未在复制前单独采样 | 1,512,144,896 B | — |
| disk4 restore allocated | 未在复制前单独采样 | 1,512,132,608 B | — |

清理后 `/data1` still used 约 2.174 TB；`datanext2-s3-2t-20261118` 与
`tiered-vgpu` 仍是两个活动大项，合计约占 92%。归档与 restore 都是当前数据
所有者，不能删除其中任一副本；恢复时先用 manifest 验证 archive，再替换
符号链接或复制回原路径。

## 边界

- 这是跨盘可恢复迁移，不是物理擦除；disk4 故障会使该符号链接失效。
- `/cpfs` 已正常卸载且 PID `3157507` 已退出；这不会删除 `cpfs-xfs` 卷或
  配置，但该导出在重新启动前不可用。
- `/data1` 的其余活动服务、模型、FPGA/QZ、jcache、media-gateway、
  `datanext2` 与 `tiered-vgpu` 均未触碰。
