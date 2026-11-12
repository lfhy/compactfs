# FUSE 属主与基础权限

`cpfs mount` 和 `cpfs new/setup/mkfs` 支持下列参数，CLI 覆盖 `[fuse]` 配置。
省略 `-c` 仍读取 `~/.compactfs/config.toml`。后台挂载和开机挂载使用同一套参数。

| CLI | TOML 键 | 默认值 | 含义 |
| --- | --- | --- | --- |
| `--uid` | `uid` | `-1` | 保留每个文件的属主；指定非负值后固定此挂载的 UID |
| `--gid` | `gid` | `-1` | 保留每个文件的属组；指定非负值后固定此挂载的 GID |
| `--umask` | `umask` | `"000"` | 文件和目录共同的 rwx 权限掩码 |
| `--fmask` | `fmask` | `"000"` | 文件额外掩码，与 umask 按位或 |
| `--dmask` | `dmask` | `"000"` | 目录额外掩码，与 umask 按位或 |
| `--allow-other` | `allow_other` | root 为 `true`，普通用户为 `false` | 允许挂载用户以外的用户访问；文件权限继续生效 |
| `--allow-dev` | `allow_dev` | `false` | 允许挂载客户端内核打开设备节点，默认 `nodev` 只保留属性 |
| `--default-permissions` | `default_permissions` | `true` | 由 Linux 内核检查属主、属组与权限 |

UID/GID 支持 `0..4294967294`；`0` 明确表示 root，`-1` 表示不固定。
掩码始终按八进制解释，接受 `022`、`22`、`0o022`，范围 `000..777`；TOML 使用带引号的字符串，避免将十进制数字误认为八进制。

## 使用参数或配置

把整个挂载的属主固定为本机某个用户，并禁止其他用户访问文件内容：

```bash
cpfs mount -c ~/.compactfs/work.toml \
  --uid 1000 --gid 1000 --umask 077 --allow-other
```

`--allow-other` 控制是否允许其他身份进入 FUSE，`--umask 077` 再用文件权限限制访问。
未配置时按实际有效 UID 判断：root 启动默认开启，普通用户默认关闭；使用 sudo 后按 root 默认值处理。
`--allow-other=false` 或 `[fuse].allow_other = false` 可显式关闭；显式 true 同样覆盖普通用户的默认值。
new/setup/mkfs 把创建时解析出的值保存到配置，后续 mount 遵守该配置；已有配置中的 false 仍生效，可通过 `--allow-other` 覆盖。
例如 root 启动 daemon、UID 1000 的应用访问时，默认已经允许该身份进入 FUSE，具体读写继续受 mode/UID/GID 限制。
非 root 挂载用户要开启该选项，系统 `/etc/fuse.conf` 需包含 `user_allow_other`；程序不会自动修改它。
这里的 UID/GID 不改变 daemon 运行身份，也不改变 backend/cache 在宿主机上的属主。

创建新卷时直接保存这些设置：

```bash
cpfs new --yes -c ~/.compactfs/team.toml \
  --root /data1/cpfs-team --mountpoint /mnt/cpfs-team \
  --uid 1000 --gid 1000 --umask 027 --fmask 111 --allow-other
cpfs mount -c ~/.compactfs/team.toml
```

对应配置片段：

```toml
[fuse]
mountpoint = "/mnt/cpfs-team"
uid = 1000
gid = 1000
umask = "027"
fmask = "111"
dmask = "000"
allow_other = true
default_permissions = true
```

此例请求创建 `0666` 文件时得到 `0640`，请求创建 `0777` 目录时得到 `0750`；调用进程自己的 umask 仍会先移除权限。
`fmask = "111"` 还会移除普通文件的执行位，不影响目录的执行/遍历位。
掩码只移除权限，不能赋予调用进程没有申请的权限。

也可修改已有配置，下次挂载生效：

```bash
cpfs config set -c ~/.compactfs/team.toml --key fuse.uid --value 1000
cpfs config set -c ~/.compactfs/team.toml --key fuse.umask --value 027
cpfs umount -c ~/.compactfs/team.toml
cpfs mount -c ~/.compactfs/team.toml
```

## 文件属主与 chmod/chown

默认 `uid = -1`、`gid = -1`：新卷根目录属于初始化进程的有效 UID/GID，已有卷保留元数据中的根目录属主。
新文件和目录记录实际 FUSE 请求者的 UID/GID。setgid 目录中的新条目继承父目录 GID，新目录同时继承 setgid 位。
内核检查普通 rwx、目录遍历、补充组、chmod/chown 的授权及 sticky 目录中的删除/重命名权限。

```bash
chmod 640 /mnt/cpfs-team/report.txt
chmod 2770 /mnt/cpfs-team/shared
chmod 1777 /mnt/cpfs-team/scratch
# 未固定对应 UID/GID 时，具有权限的用户可以修改属主：
chown 1001:1002 /mnt/cpfs-team/report.txt
```

显式固定 UID/GID 后，Lookup、Getattr 和 READDIRPLUS 返回统一身份，新建条目也持久化该身份。
挂载本身不会批量改写已有条目的属主；移除覆盖后重新挂载，可看到原有属主。
固定 UID 或 GID 时，chown 试图改变对应字段会返回 `EPERM`；未固定的字段仍可正常修改。

umask/fmask/dmask 同时限制属性回复、创建和 chmod；已有元数据不会仅因挂载被重写，创建或 chmod 后的有效 mode 会持久化。
`chmod 777` 不能恢复被挂载掩码屏蔽的位；`chmod 000` 保持为 `000`，不会被 go-fuse 补成 `0644/0755`。
正常的属性/目录缓存仍然生效，未增加每次读写的用户态权限查询。

默认启用 FUSE 的 `default_permissions`，依靠内核执行 DAC，含补充组检查；可用 `--default-permissions=false` 显式关闭内核检查。
当前未实现 POSIX ACL/xattr，不能将基础权限视为 ACL 支持。相关机制见 [Linux FUSE 文档](https://docs.kernel.org/filesystems/fuse/fuse.html#mount-options)和 [go-fuse 属性处理](https://github.com/hanwen/go-fuse/blob/v2.12.1/fs/bridge.go#L272)。

## Go 接口与导出边界

FUSE 专属参数放在 `export/fuse.Options`，共享存储仍通过 `fs/option` 创建：

```go
uid, gid := uint32(1000), uint32(1000)
server, err := compactfuse.Mount(storage, mountpoint, compactfuse.Options{
    UID: &uid, GID: &gid,
    Umask: 0o027, Fmask: 0o111,
    Mount: gofuse.MountOptions{AllowOther: true},
})
// compactfuse: github.com/lfhy/compactfs/export/fuse
// gofuse: github.com/hanwen/go-fuse/v2/fuse
// 检查 err；先卸载并等待 server，再关闭 storage。
```

UID/GID 为 nil 时保留原始身份，指向 0 时明确固定为 root；Mount 会复制配置值。
`DisablePermissions` 默认 false，因此零值 Options 也开启内核权限检查。

Afero 直接操作同一份持久化 mode/UID/GID，不经过 Linux VFS，不应用这个挂载的身份映射或掩码；应用自行决定调用者权限。
NBD/blk 导出原始块，文件访问权限由块设备之上的 guest 文件系统负责。因此这些参数不加入共享存储选项，也不改变块读写路径。

## 验证

```bash
CGO_ENABLED=0 GOWORK=off go test ./cmd/... ./export/fuse ./fs/meta
# Linux、root、/dev/fuse 和 fusermount3，使用测试专属临时挂载：
COMPACTFS_TEST_FUSE=1 CGO_ENABLED=0 GOWORK=off \
  go test ./export/fuse -run '^TestMountedPermissions$' -count=1 -v
```

内核用例分别运行 bbolt/Pebble，切换实际进程凭据验证属主、补充组、chmod 000、拒绝越权读写/chmod/chown、setgid 继承和 sticky 保护。
CLI 实测另覆盖固定 UID/GID、掩码、后台挂载、同步卸载/重挂，以及非 root 用户创建并挂载新卷；证据见 [验证记录](fuse-permissions-validation-20261105.json)。
