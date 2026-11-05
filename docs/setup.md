# 创建文件系统与挂载配置

`compactfs setup`、`compactfs new`、`compactfs mkfs` 是同一个创建引导。
默认将配置保存到 `~/.compactfs/config.toml`，初始化新的卷元数据及 backend，
不覆盖已有配置或元数据，不执行磁盘分区、格式化块设备，也不会自动创建 S3 bucket。
每个卷使用独立配置、元数据和缓存目录。

## 安装和交互创建

```bash
make install
# 安装 /usr/local/bin/compactfs，cpfs 是指向 compactfs 的相对符号链接。
# 可选：make install PREFIX="$HOME/.local"

cpfs new       # 默认创建 ~/.compactfs/config.toml
cpfs mount     # 默认读取 ~/.compactfs/config.toml
```

`-c` 是可选参数。`cpfs config path` 查看默认配置的实际路径；创建或操作其他卷时显式传 `-c /path/to/volume.toml`，包括后续的 mount、history、quota 等命令。

引导依次选择本地状态根目录、挂载点、存储布局、成员、算法、元数据引擎、
缓存及 quota。成员可以混合本地路径、S3 URI 和用于测试的 Memory。
S3 兼容 endpoint/region 可在引导中填写；每个成员的独立设置可在生成的 TOML 中编辑。
凭据默认使用 AWS SDK 配置链，不需要复制到配置文件。
文件以 0600 权限原子创建，初始化失败时保留配置并报告错误。

不指定 root 时，本地状态放在配置目录下的 `volumes/<配置名>/`；
元数据 `metadata.db`、raw/编码缓存 `cache/`、阵列暂存 `spool/` 和 daemon 日志分别保存。
大数据卷建议选择本地 SSD/NVMe 路径。默认缓存上限 100 GiB，按使用量增长，不预分配整个容量。

## 非交互创建

```bash
cpfs mkfs --yes -c /data1/my-volume.toml \
  --root /data1/my-volume \
  --mountpoint /mnt/my-volume \
  --codec gzip --cache-bytes 100GiB --quota 1TiB

cpfs mount -c /data1/my-volume.toml
```

只生成配置、延后初始化（例如尚未准备好 S3 凭据）：

```bash
cpfs setup --yes --config-only -c /data1/hybrid.toml \
  --root /data1/hybrid --mountpoint /mnt/hybrid \
  --level raid1 \
  --members '/data1/hybrid-nvme,s3://my-bucket/compactfs-mirror'
# 准备 bucket/凭据并检查配置后：
cpfs mount -c /data1/hybrid.toml
```

通用 EC：

```bash
cpfs new --yes --config-only -c /data1/ec.toml \
  --root /data1/ec-state --level ec --data-shards 4 --parity-shards 2 \
  --members '/disk1/cpfs,/disk2/cpfs,/disk3/cpfs,/disk4/cpfs,s3://bucket-a/ec,s3://bucket-b/ec'
```

示例中的磁盘和 bucket 需替换成实际的独立存储。RAID/EC 可用模式、容量开销、故障边界和 Go 接入见[对象阵列](storage-arrays.md)。
`--members` 可重复或使用逗号分隔；本地路径也接受 `local:/absolute/path`。
不填 members 时创建布局所需的最少成员目录，适合本机试用；这些目录不会自动变成独立故障域。
Memory 成员只用于进程存活期间的测试，退出会丢失内容。

## 挂载参数保持完整

`setup` 是创建入口，现有 mount 参数全部保留。CLI 覆盖 TOML，
位置参数覆盖 `--mountpoint` / `[fuse].mountpoint`。例如：

```bash
cpfs mount -c /data1/my-volume.toml --workers 8 --read-cache-bytes 256MiB
cpfs mount /mnt/other -c /data1/my-volume.toml --quota 2TiB
cpfs mount --help
```

也可以沿用参数式启动，无需引导或配置文件：

```bash
cpfs mount /mnt/direct \
  --backend /data1/direct/backend --metadata /data1/direct/metadata.db \
  --cache /data1/direct/cache --codec gzip --worker-mode auto
```

已初始化卷的 chunk 大小、分块策略、阵列 ID/几何等固定项仍必须匹配；
参数覆盖不会把已有数据自动转换为另一种格式。

## 后台进程与卸载

显式 `-c /path/config.toml` / `--config` 挂载默认后台运行；
setup 生成的配置另外设置 `[daemon].enabled=true`，直接读取默认配置时同样生效。
只有 FUSE 与诊断接口实际启动成功，父进程才返回成功并输出 PID 与日志路径。
失败或超时返回非零状态，不能把“已经创建子进程”当作挂载成功。

```bash
cpfs mount -c /data1/my-volume.toml --foreground   # 调试、systemd
cpfs mount -c /data1/my-volume.toml --daemon=false
cpfs mount /mnt/direct --daemon                  # 参数式启动也可后台运行

cpfs stat /mnt/my-volume
cpfs log /mnt/my-volume --tail 50
cpfs sync /mnt/my-volume --timeout 10m
fusermount3 -u /mnt/my-volume
```

不显式指定配置且配置中没有 daemon 设置时，参数式 mount 保持前台行为。
后台进程继承原 cwd、环境和完整参数，独立会话运行；默认日志为
`~/.compactfs/run/mount-<挂载点散列>.log`，setup 则设置为卷 root 下的 `mount.log`。
可以用 `--daemon-log` / `daemon.log_file` 调整，`--startup-timeout` / `daemon.startup_timeout` 设置启动等待时间，默认 60s。
关闭终端不影响已成功启动的后台挂载；正常卸载后会关闭 worker、排空写入并完成最终元数据备份。

本地 raw 写回同步和 backend 提交的边界不变：
`fsync local` 确认本地恢复，`cpfs sync` 或 `--sync-mode backend` 等待压缩和阵列全部所选成员提交。

## 可选逐次历史

引导默认关闭修改历史，也可 `new --yes --history` 显式开启；生成 `[storage.history]` 的 enabled/mode/journal_bytes/journal_codec/max_versions/max_age/max_bytes。`--history-max-versions`、`--history-max-age`、`--history-max-bytes` 可在创建或完整 mount/blk 参数中设置。高吞吐用 `--history-mode journal` 配合 raw cache，Write 记本地增量、fsync 确认本地，backend sync/backup 提交远端；默认 backend 仍逐次远端确认，保留操作前内容；恢复用离线 `history restore`。使用与性能边界见[文件历史](history.md)。
