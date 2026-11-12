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
`--members` 可重复或使用逗号分隔；支持本地路径、`local:/absolute/path`、`s3://bucket/prefix` 和测试用的 `memory`。本地成员可放在独立 XFS 挂载点内，setup 不创建或格式化文件系统。未识别的位置 scheme 会在发布配置、创建存储目录之前报错；带冒号的本地相对路径可用显式 `local:` 前缀。
不填 members 时创建布局所需的最少成员目录，适合本机试用；这些目录不会自动变成独立故障域。
Memory 成员只用于进程存活期间的测试，退出会丢失内容。

## 挂载参数保持完整

`setup` 是创建入口，现有 mount 参数全部保留。CLI 覆盖 TOML，
位置参数覆盖 `--mountpoint` / `[fuse].mountpoint`。例如：

```bash
cpfs mount -c /data1/my-volume.toml --workers 8 --read-cache-bytes 256MiB
cpfs mount /mnt/other -c /data1/my-volume.toml --quota 2TiB
cpfs mount -c /data1/my-volume.toml --statfs-mode physical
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

容量显示默认 `logical`，让 `df` 显示命名空间逻辑占用；`--statfs-mode physical` 查看真实后端物理空间，即使设置了 quota 也使用物理口径。无 quota 的 logical 总量为“逻辑已用 + 物理空闲”，会随占用变化，不是固定压缩倍数预算；有 quota 时显示独立逻辑额度。该选项只影响显示，不改变配额门禁或卷格式。

`setup/new/mkfs` 也接受并保存 `--statfs-mode`；省略时保存默认 logical。配置文件可设置：

```toml
[storage]
statfs_mode = "logical" # 可选 physical
```

SDK 对应 `option.WithStatFSMode("logical")` / `Config.StatFSMode`；blk 使用 `[block.storage] statfs_mode`，NBD 几何保持固定。物理池去重、容量未知和远程限制见[容量说明](storage-arrays.md#容量与-df)。

基础权限也可通过 mount/new 参数设置并保存到 `[fuse]`：

```bash
cpfs mount -c /data1/my-volume.toml --uid 1000 --gid 1000 --umask 027 --allow-other
```

支持 `--fmask`、`--dmask` 和默认开启的 `--default-permissions`；默认 UID/GID 为 -1，使用原始属主与实际创建者。
未指定 `allow-other` 时 root 默认开启、普通用户默认关闭；new 保存当前解析值，显式 CLI/TOML 值优先。
具体权限、setgid/sticky、chmod/chown 和 Go 接入见 [FUSE 权限](fuse-permissions.md)。

## Unix 路径 socket 与 FIFO

Linux FUSE 支持 Unix socket 的文件系统路径和 FIFO（命名管道）。应用可将监听路径设为 `/mnt/my-volume/app.sock`，或使用 `mkfifo -m 600 /mnt/my-volume/events.fifo`；无需新增 CLI/TOML 开关。创建沿用挂载的属主、权限掩码和 setgid 继承，支持属性查询、chmod/chown、重命名和 unlink。设备节点和符号链接分别见[设备节点](#设备节点)与[符号链接](#符号链接)。

compactfs 仅保存这些节点的类型、路径与属性，size 为零且没有数据 chunk；普通创建和元数据同步仍遵守原有确认边界。socket 连接、监听状态和 FIFO 缓冲由当前主机内核拥有，通信不经过压缩、backend 或集群文件数据 RPC。通信限于同一主机的同一挂载视图，使用远程 backend 或远程 Meta 也不会获得跨主机 IPC。

同步、备份、恢复和重挂可以保留路径元数据，不能恢复正在监听的进程、连接或尚未读取的消息。恢复后的 `.sock` 路径不代表已有服务监听，应用需管理自己的监听生命周期。SDK 可通过共享 `core.Access.Create` 创建 KindSocket / KindFIFO 元数据；Afero 可查询和管理路径，但不通过普通文件句柄传递 IPC 数据。NBD 仍导出普通稀疏卷，guest 内的 socket/FIFO 由 guest 文件系统和内核处理。

## 硬链接

同一 compactfs 卷内可用 `ln` 为非目录 inode 增加名字，无需配置开关：

```bash
printf 'shared\n' > /mnt/my-volume/source.txt
ln /mnt/my-volume/source.txt /mnt/my-volume/alias.txt
stat -c '%i %h %n' /mnt/my-volume/source.txt /mnt/my-volume/alias.txt
rm /mnt/my-volume/source.txt
cat /mnt/my-volume/alias.txt
```

两个名字的 inode 相同，链接数为 2；写入、截断和属性修改对所有名字可见。删除或重命名一个名字不删除其他链接，
最后一个名字消失才释放该 inode 的逻辑配额并退休引用。新增链接不复制 chunk，也不重复计算逻辑用量。
删除或覆盖已打开 inode 的最后链接会移除名字；已有文件 FD 仍可读写和查询属性，链接数为 0。打开目录被删除/覆盖后仍可 fstat；最后句柄关闭且后台任务结束后回收 inode、逻辑配额和缓存 pin。进程重启会清理没有存活句柄的持久 orphan。
若已释放的共享句柄仍有待提交任务，最终删除会先等待并重新检查，提交失败则保留 inode；raw 队列仍沿用原有退休屏障。
不支持目录硬链接或跨卷硬链接。Afero 的具体 `*FS` 提供 `Link(oldname, newname)`；
共享 SDK/远程入口使用 `core.Access.Link`，删除和重命名所选名字使用 `Unlink(parent, name)` / `RenameEntry(...)`。`RenameEntryFlags(..., meta.RenameNoReplace)` 仅在目标不存在时移动；`meta.RenameExchange` 在单条事务中交换已有名字，可交换文件与非空目录。FUSE 对应 Linux `renameat2`，具体行为与验证见 [rename-flags.md](rename-flags.md)。
FUSE 重命名支持普通替换，不支持 `renameat2` 的特殊 flags。
完整元数据备份保留链接关系；按文件历史恢复会生成新 inode，边界见[历史版本](history.md)。

## 符号链接

FUSE 支持 `ln -s target link` 和 `readlink link`，无需配置开关；目标可相对、绝对或悬空。目标按原始字节保存，长度为 1..4095 字节且不含 NUL，mode 为 `0777`，不占普通文件的逻辑 payload 配额。`lstat` 查询链接本身，普通打开跟随目标；删除、改名或硬链接 symlink 操作链接本身。完整元数据备份、历史和跨引擎迁移保留目标及时间属性。

FUSE 由客户端内核解释目标：相对目标从链接所在目录解析，绝对目标从客户端主机根解析。SDK 的 `core.ResolvePath` 与 Afero 将绝对目标限制在当前 Access 卷根；最多跟随 40 次，循环返回 `ELOOP`。不同入口共享同一持久目标字节，但绝对目标的解析根不同。远程 files 服务只处理认证命名空间内的 inode，target 不能切换服务端命名空间。NBD 导出普通块镜像，没有链接路径操作。

```bash
ln -s source.txt /mnt/my-volume/current
readlink /mnt/my-volume/current
cat /mnt/my-volume/current
```

当前开发格式为 metadata schema6；旧 schema3/4/5 卷明确拒绝，不自动升级。卷格式和 codec registry 仍为 v2，详见[持久格式](format.md)。

## 设备节点

FUSE 支持字符设备与块设备的 `mknod`、stat、chmod/chown、硬链接、重命名和删除。元数据保存设备类型及 Linux major/minor 编码，不保存设备内容，size 为零且没有 chunk；完整备份、历史恢复和跨引擎迁移保留这些属性。设备节点不计普通文件逻辑 payload 配额。

默认使用 `nodev`：可以保存和查询节点，打开设备由内核拒绝。需要使用设备时显式配置：

```bash
cpfs mount -c /data1/my-volume.toml --allow-dev
```

```toml
[fuse]
allow_dev = false # true 时允许客户端内核打开设备；CLI --allow-dev=false 可覆盖
```

`setup/new/mkfs` 同样接受并保存此参数。SDK 可在 `fuse.Options.Mount.Options` 设置 `dev`，默认保持 `nodev`。设备操作由挂载客户端内核按本机设备号处理，不经过 core 的压缩或远程文件数据流；远程 Meta 返回相同设备号也不会访问存储服务器上的对应设备。是否允许 mknod 和打开仍遵守客户端内核权限。Afero 通过 Stat/Readdir/Sys 识别设备属性，普通 Open 明确拒绝；NBD 的卷 inode 仍必须是普通文件，不增加路径设备操作。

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
cpfs umount -c /data1/my-volume.toml
# 或按实际挂载点卸载：
cpfs umount /mnt/my-volume
```

不显式指定配置且配置中没有 daemon 设置时，参数式 mount 保持前台行为。
后台进程继承原 cwd、环境和完整参数，独立会话运行；默认日志为
`~/.compactfs/run/mount-<挂载点散列>.log`，setup 则设置为卷 root 下的 `mount.log`。
可以用 `--daemon-log` / `daemon.log_file` 调整，`--startup-timeout` / `daemon.startup_timeout` 设置启动等待时间，默认 60s。
关闭终端不影响已成功启动的后台挂载；正常卸载后会关闭 worker、排空写入并完成最终元数据备份。

`cpfs umount` 读取配置中的 `[fuse].mountpoint`，位置参数优先；省略 `-c` 使用默认配置。
Linux 上核对 `/proc/self/mountinfo` 中的 compactfs 身份，先通过诊断接口等待 backend 同步成功，
再调用 `fusermount3 -u`；不会卸载其他文件系统，不做 lazy/force 卸载。同步失败或超时保留挂载并报错。
卸载 CLI 创建的卷时等待同一程序的挂载进程释放存储后退出，便于立即重挂。
总超时默认 10 分钟，例如 `cpfs umount /mnt/my-volume --timeout 30m`。
操作前先停止应用写入；进程崩溃或诊断接口不可用时会拒绝跳过同步，故障恢复可按实际情况使用系统 `fusermount3 -u`。

## 开机自动挂载

已保存配置的文件系统使用当前用户的 crontab：

```bash
cpfs service enable                       # 默认 ~/.compactfs/config.toml
cpfs service enable -c /data1/my-volume.toml
crontab -l                                # 查看 @reboot 任务

cpfs mount -c /data1/my-volume.toml          # 立即挂载
cpfs umount -c /data1/my-volume.toml         # 仅卸载当前挂载
cpfs service disable -c /data1/my-volume.toml
```

`enable` 只注册开机任务，不会立即挂载；`disable` 只移除该配置的任务，不卸载当前卷。
配置路径按绝对路径标识，一份配置最多保留一条 compactfs 任务；重复 enable 更新它，保留其他卷及用户已有任务。
disable 不需要配置文件仍然存在或内容有效。省略 `-c` 时同样管理默认配置。
使用挂载所属用户执行命令；`sudo` 会改为 root 的 crontab、HOME 和默认配置。

也可通过创建/挂载参数注册：

```bash
cpfs new --yes -c /data1/another.toml --root /data1/another \
  --mountpoint /mnt/another --auto-mount
cpfs mount -c /data1/another.toml --auto-mount
```

`-auto-mount` 与 `--auto-mount` 等价，默认关闭；`--auto-mount=false` 仅跳过此次注册，
取消已有任务使用 `service disable`。new/setup/mkfs 在配置创建及初始化成功后注册，
`--config-only` 则在配置保存后注册；注册失败保留已创建的配置并报错，可单独重试 enable。
mount 在 FUSE/诊断接口实际就绪后注册；后台启动失败不会留下新任务。
若挂载已成功但更新 crontab 失败，会明确报告当前挂载仍在运行。

生成的 `@reboot` 命令使用实际程序和配置的绝对路径，保留注册时的工作目录；mount 的显式参数也会保存。
启动时强制 daemon、关闭 auto-mount 和 new-volume 的一次性副作用；不会在每次开机时重复修改 crontab。
程序、配置及工作目录需要长期保留，建议先 `make install`；更新安装位置后重新 enable。
执行完整参数会将它们写入用户 crontab，S3 凭据优先使用配置文件或 AWS 凭据文件。

父进程的开机输出追加到 `~/.compactfs/run/service-<配置路径 SHA-256>.log`，enable 会显示实际路径；
daemon 自身日志仍按 `daemon.log_file` / `--daemon-log` 配置。
系统需要安装 crontab，并已启用 cron/crond。cron 不加载交互 shell 配置，
不会复制当前 shell 中的临时 AWS Token、PATH 等环境变量；确保该用户能在 cron 环境访问 FUSE、backend、凭据及 FPGA 驱动。
`@reboot` 在 cron 启动阶段运行，不提供磁盘、网络或 XDMA 的依赖排序，也没有自动重试；
外部挂载和设备要由系统启动流程先准备好。语法与环境语义见 [Cronie crontab 手册](https://github.com/cronie-crond/cronie/blob/master/man/crontab.5)。

本机验证使用隔离 crontab 替身，真实 `crontab -T` 检查生成语法，并在精简环境执行生成的启动命令：
真实 FUSE 读写、两种 umount、立即重挂、禁用后继续运行、backend 同步失败保留挂载、启动失败不注册均通过。
带空格、引号、百分号和反斜杠的配置/工作目录也已验证。未重启整台服务器，也未改动已有用户 crontab。
命令、二进制 SHA-256、预期失败和测试结果见[验证记录](service-validation-20261105.json)。

本地 raw 写回同步和 backend 提交的边界不变：
`fsync local` 确认本地恢复，`cpfs sync` 或 `--sync-mode backend` 等待压缩和阵列全部所选成员提交。

## 可选逐次历史

引导默认关闭修改历史，也可 `new --yes --history` 显式开启；生成 `[storage.history]` 的 enabled/mode/journal_bytes/journal_codec/max_versions/max_age/max_bytes。`--history-max-versions`、`--history-max-age`、`--history-max-bytes` 可在创建或完整 mount/blk 参数中设置。高吞吐用 `--history-mode journal` 配合 raw cache，Write 记本地增量、fsync 确认本地，backend sync/backup 提交远端；默认 backend 仍逐次远端确认，保留操作前内容；恢复用离线 `history restore`。使用与性能边界见[文件历史](history.md)。
