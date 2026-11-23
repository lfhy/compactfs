# `/data1` 模型根可恢复迁移（2026-11-24e）

用户再次明确要求清理 `/data1`，并允许使用其他磁盘；同时澄清 100k 指文件或
操作数量，不要求每个对象使用大正文。本轮只迁移没有可见进程 fd/cwd、没有嵌套
挂载、没有事务写入的固定根 `/data1/models`。这不是物理擦除，也不是对活跃
`datanext2`、`tiered-vgpu`、jcache 或 media-gateway 数据的处置。

`models` 此前被视为需要保护的数据。本轮改变其布局的判断是：用户连续要求清理
并明确授权使用其他盘，当前 PID namespace 中未发现可见引用，源根是固定顶层
目录且没有嵌套挂载。若所有者仍需要原位目录，必须在停写并验证归档后按下方恢复
步骤替换符号链接。

## 清单与所有者

固定根清单：

[`scripts/data1-cleanup-20261124e-roots.txt`](../scripts/data1-cleanup-20261124e-roots.txt)

```text
models
```

固定清单 SHA-256：

```text
3fc5892ce010bdf4a7171c8e598f5fe04ae2711c0a979a056a7b63e08421b998  scripts/data1-cleanup-20261124e-roots.txt
```

隔离运行根：

```text
/srv/compactfs-xfs/disk2/data1-idle-models-cleanup-20261124e.1ptdvIss
```

manifest：

```text
/srv/compactfs-xfs/disk2/data1-idle-models-cleanup-20261124e.1ptdvIss/manifest.json
```

manifest SHA-256：

```text
2f492011b9a3431e5626c846eb88e5b6efdc97e9f3541fa303fe5dcb08917ffa  manifest.json
```

`archive/data` 是当前 `/data1/models` 兼容路径的数据所有者；`restore` 是独立、
非 reflink 恢复演练副本。两者均不得作为临时空间删除。

## 扫描、复制与验证

执行命令均从仓库根目录运行：

```bash
runroot=/srv/compactfs-xfs/disk2/data1-idle-models-cleanup-20261124e.1ptdvIss
ionice -c2 -n7 nice -n10 python3 -B scripts/archive-data1-roots.py scan \
  --root-list scripts/data1-cleanup-20261124e-roots.txt \
  --out "$runroot/manifest.json"
ionice -c2 -n7 nice -n10 python3 -B scripts/archive-data1-roots.py copy \
  --root-list scripts/data1-cleanup-20261124e-roots.txt \
  --archive "$runroot/archive"
python3 -B scripts/archive-data1-roots.py verify \
  --root-list scripts/data1-cleanup-20261124e-roots.txt \
  --manifest "$runroot/manifest.json" \
  --payload "$runroot/archive/data"
cp -a --reflink=never "$runroot/archive/data/." "$runroot/restore/"
python3 -B scripts/archive-data1-roots.py verify \
  --root-list scripts/data1-cleanup-20261124e-roots.txt \
  --manifest "$runroot/manifest.json" \
  --payload "$runroot/restore"
roots_sha=$(sha256sum scripts/data1-cleanup-20261124e-roots.txt | cut -d' ' -f1)
python3 -B scripts/archive-data1-roots.py remove \
  --root-list scripts/data1-cleanup-20261124e-roots.txt \
  --manifest "$runroot/manifest.json" \
  --expect-roots-sha256 "$roots_sha"
```

实际结果：

- scan：1 根、1,770 entries、1,521 文件、245 目录、4 符号链接、
  0 hardlink group、46,308,035,605 逻辑字节；
- copy：1,521 文件，29.932 s；复制使用 `O_NOATIME`、`O_NOFOLLOW` 和安全
  相对路径，保留稀疏空洞并复核源 inode、尺寸和元数据；
- archive verify：`{"ok":true,"entries":1770}`；
- restore：独立 `cp -a --reflink=never`，没有共享 reflink 数据块；
- restore verify：`{"ok":true,"entries":1770}`；
- remove：`{"removed_entries":1770,"roots":1}`；删除前重新校验固定清单 SHA、
  manifest、源 `(dev, ino, mode)`、嵌套挂载和当前 PID namespace 可见引用。

disk2 当前分配块：

| 路径 | 分配字节 |
|---|---:|
| `archive` | 46,311,768,064 B |
| `restore` | 46,311,763,968 B |

## 兼容路径与恢复

删除后原路径发布为指向归档的绝对符号链接：

```text
/data1/models
  -> /srv/compactfs-xfs/disk2/data1-idle-models-cleanup-20261124e.1ptdvIss/archive/data/models
```

已通过该路径读取 `qwen38-9b-distill/model.safetensors`；归档中该文件大小为
19,306,305,296 B，元数据可访问。

恢复为 `/data1` 本地实体目录时，必须：

1. 停止所有会读写 `/data1/models` 的进程，并确认没有打开句柄；
2. 校验上方固定清单 SHA、manifest SHA 和 archive；
3. 将 archive 复制到同文件系统的临时目录并再次验证；
4. 原子替换 `/data1/models` 符号链接，最后按所有者要求删除旧归档。

不得只删除符号链接或只删除 `archive`/`restore` 中的任一副本。

## 空间结算

| 项目 | 操作前 | 操作后 | 变化 |
|---|---:|---:|---:|
| `/data1` used | 2,174,302,281,728 B | 2,127,987,732,480 B | -46,314,549,248 B |
| `/data1` available | 1,664,578,113,536 B | 1,710,892,662,784 B | +46,314,549,248 B |
| `/data1` inode used | 27,939 | 26,170 | -1,769 |

当前 `/data1` 约 2.128 TB used、1.711 TB available、26,170 inode used。
主体仍是活动的 `datanext2-s3-2t-20261118` 与 `tiered-vgpu`；没有停服务或删除
这两组数据。该结果只说明一个 46.3 GB 逻辑模型根已迁移，不能表述为 `/data1`
已清空或整体容量问题已解决。

## 边界

- 这是跨盘可恢复迁移，不是物理擦除。disk2 故障会使 `/data1/models` 符号链接
  失效，即使 disk2 上仍有 archive 和 restore 两份数据。
- archive 与 restore 都是当前数据所有者；二者各自约占 46.3 GB。
- 本轮清理前的定向审计曾使用普通 `find`/`du`，可能改变部分目录或链接的 atime；
  归档工具自身使用 no-atime/O_NOFOLLOW 和安全复制，但不能宣称整轮零元数据影响。
- 可见引用检查只覆盖当前 PID namespace 与当前挂载视图；不能证明其他 mount
  namespace、非合作写者或扫描后新打开者一定不存在。
- `/data1` 的 datanext2、tiered-vgpu、jcache、media-gateway、FPGA/QZ 和其他
  活动服务未触碰。
